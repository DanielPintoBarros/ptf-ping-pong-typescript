import { of, throwError } from 'rxjs';
import type { OutboxMessage } from './outbox-message.entity.js';
import { OUTBOX_RELAY_LOCK_ID, OutboxRelay } from './outbox.relay.js';

const message = (eventId: string, overrides: Partial<OutboxMessage> = {}): OutboxMessage =>
  ({
    position: '1',
    eventId,
    topic: 'ping.events',
    messageKey: 'ping-1',
    eventType: 'PingRequested',
    payload: { eventId } as never,
    attempts: 0,
    createdAt: new Date(),
    publishedAt: null,
    nextAttemptAt: new Date(),
    lastError: null,
    parkedAt: null,
    discardedAt: null,
    ...overrides,
  }) as OutboxMessage;

/** Builds an error shaped like the ones kafkajs throws (matched by name/type, as in production). */
const kafkaError = (name: string, extra: Record<string, unknown> = {}): Error =>
  Object.assign(new Error(`${name} happened`), { name, ...extra });

const brokerDown = () => kafkaError('KafkaJSConnectionError');
const messageTooLarge = () => kafkaError('KafkaJSProtocolError', { type: 'MESSAGE_TOO_LARGE', retriable: false });

describe('OutboxRelay', () => {
  /** `find` stands for the publishable-rows query (the query builder's getMany). */
  const find = vi.fn();
  const queryBuilder = {
    where: () => queryBuilder,
    andWhere: vi.fn(() => queryBuilder),
    orderBy: () => queryBuilder,
    limit: () => queryBuilder,
    getMany: () => find(),
  };
  const repo = { createQueryBuilder: () => queryBuilder, update: vi.fn() };
  const kafka = { emit: vi.fn() };
  const runner = {
    connect: vi.fn(),
    startTransaction: vi.fn(),
    query: vi.fn(),
    rollbackTransaction: vi.fn(),
    release: vi.fn(),
  };
  const dataSource = { createQueryRunner: vi.fn() };
  let relay: OutboxRelay;

  const lockAcquired = (acquired: boolean) => runner.query.mockResolvedValue([{ acquired }]);
  const emitted = () => kafka.emit.mock.calls.map(([, msg]) => (msg as { value: { eventId: string } }).value.eventId);

  beforeEach(() => {
    vi.resetAllMocks();
    queryBuilder.andWhere.mockImplementation(() => queryBuilder);
    dataSource.createQueryRunner.mockReturnValue(runner);
    lockAcquired(true);
    find.mockResolvedValue([]);
    relay = new OutboxRelay(repo as never, kafka as never, dataSource as never);
  });

  it('publishes pending rows with key, value and headers, and marks them as published', async () => {
    find.mockResolvedValueOnce([message('e1'), message('e2')]);
    kafka.emit.mockReturnValue(of(undefined));

    await expect(relay.publishPending()).resolves.toBe(2);

    expect(kafka.emit).toHaveBeenCalledWith('ping.events', {
      key: 'ping-1',
      value: { eventId: 'e1' },
      headers: { 'event-type': 'PingRequested', 'event-id': 'e1' },
    });
    expect(repo.update).toHaveBeenCalledWith({ eventId: 'e1' }, { publishedAt: expect.any(Date) });
    expect(repo.update).toHaveBeenCalledWith({ eventId: 'e2' }, { publishedAt: expect.any(Date) });
  });

  it('only queries rows not held back by an earlier parked or backing-off row of the same aggregate', async () => {
    await relay.publishPending();

    const conditions = queryBuilder.andWhere.mock.calls.map(([sql]) => sql as string).join('\n');
    expect(conditions).toContain('o.parked_at IS NULL');
    expect(conditions).toContain('o.discarded_at IS NULL');
    expect(conditions).toContain('o.next_attempt_at <= now()');
    expect(conditions).toMatch(/NOT EXISTS[\s\S]*earlier\.message_key = o\.message_key[\s\S]*earlier\.position < o\.position/);
  });

  it('drains the backlog in batches until nothing is publishable', async () => {
    find
      .mockResolvedValueOnce([message('e1'), message('e2')])
      .mockResolvedValueOnce([message('e3'), message('e4')])
      .mockResolvedValueOnce([message('e5')]);
    kafka.emit.mockReturnValue(of(undefined));

    await expect(relay.publishPending(2)).resolves.toBe(5);

    expect(find).toHaveBeenCalledTimes(4); // the last query comes back empty
    expect(repo.update).toHaveBeenCalledTimes(5);
  });

  it('a publish request during a cycle does not overlap it: runs another cycle when it ends', async () => {
    let release!: () => void;
    find.mockReturnValueOnce(new Promise((resolve) => (release = () => resolve([]))));

    const first = relay.tick();
    await vi.waitFor(() => expect(find).toHaveBeenCalledTimes(1)); // cycle is now publishing
    relay.publishPendingNow(); // arrives mid-cycle: must neither run in parallel nor be lost
    expect(find).toHaveBeenCalledTimes(1);

    release();
    await first;
    expect(find).toHaveBeenCalledTimes(2);
  });

  describe('send failures (ADR-0012)', () => {
    it('transient error: schedules the retry with backoff, stops the cycle and pauses the relay', async () => {
      find.mockResolvedValueOnce([message('e1'), message('e2', { messageKey: 'ping-2' })]);
      kafka.emit.mockReturnValueOnce(throwError(brokerDown)).mockReturnValue(of(undefined));
      const before = Date.now();

      await relay.tick();

      expect(emitted()).toEqual(['e1']); // e2 is another aggregate, but the broker is down: don't hammer it
      const [where, changes] = repo.update.mock.calls[0] as [object, Record<string, unknown>];
      expect(where).toEqual({ eventId: 'e1' });
      expect(changes).toMatchObject({ attempts: 1, lastError: expect.stringContaining('KafkaJSConnectionError') });
      expect((changes.nextAttemptAt as Date).getTime()).toBeGreaterThanOrEqual(before + 800); // 1 s - 20 % jitter
      expect(changes).not.toHaveProperty('parkedAt');

      await relay.tick(); // still inside the backoff window
      expect(find).toHaveBeenCalledTimes(1);
      expect(runner.connect).toHaveBeenCalledTimes(1);
    });

    it('transient errors are never parked, however many attempts', async () => {
      find.mockResolvedValueOnce([message('e1', { attempts: 500 })]);
      kafka.emit.mockReturnValue(throwError(brokerDown));

      await relay.publishPending();

      expect(repo.update.mock.calls[0][1]).not.toHaveProperty('parkedAt');
      // the delay is capped at 5 min (+20 % jitter)
      const next = (repo.update.mock.calls[0][1] as { nextAttemptAt: Date }).nextAttemptAt.getTime();
      expect(next - Date.now()).toBeLessThanOrEqual(6 * 60_000);
    });

    it('permanent error: parks the row, holds the rest of its aggregate, other aggregates keep flowing', async () => {
      find.mockResolvedValueOnce([
        message('a1', { messageKey: 'agg-a' }),
        message('b1', { messageKey: 'agg-b' }),
        message('a2', { messageKey: 'agg-a' }),
        message('b2', { messageKey: 'agg-b' }),
      ]);
      kafka.emit.mockReturnValueOnce(throwError(messageTooLarge)).mockReturnValue(of(undefined));

      await expect(relay.publishPending()).resolves.toBe(2);

      expect(emitted()).toEqual(['a1', 'b1', 'b2']); // a2 must not overtake the parked a1
      expect(repo.update).toHaveBeenCalledWith(
        { eventId: 'a1' },
        { attempts: 1, lastError: expect.stringContaining('MESSAGE_TOO_LARGE'), parkedAt: expect.any(Date) },
      );
      expect(repo.update).not.toHaveBeenCalledWith({ eventId: 'a2' }, expect.anything());
      expect(find).toHaveBeenCalledTimes(2); // went on after parking; the next query is empty
    });

    it('unclassified error: backs off its aggregate only, the other aggregates keep flowing', async () => {
      find.mockResolvedValueOnce([
        message('a1', { messageKey: 'agg-a', attempts: 18 }),
        message('a2', { messageKey: 'agg-a' }),
        message('b1', { messageKey: 'agg-b' }),
      ]);
      kafka.emit.mockReturnValueOnce(throwError(() => new Error('something odd'))).mockReturnValue(of(undefined));

      await relay.tick();

      expect(emitted()).toEqual(['a1', 'b1']); // a2 waits behind a1
      expect(repo.update.mock.calls[0][1]).toMatchObject({ attempts: 19, nextAttemptAt: expect.any(Date) });
      expect(repo.update.mock.calls[0][1]).not.toHaveProperty('parkedAt');

      await relay.tick(); // not paused: the broker answered b1
      expect(find).toHaveBeenCalledTimes(3);
    });

    it('two failed sends in a row: assumes the broker is the problem and pauses', async () => {
      find.mockResolvedValueOnce([message('a1', { messageKey: 'agg-a' }), message('b1', { messageKey: 'agg-b' })]);
      kafka.emit.mockReturnValue(throwError(() => new Error('something odd')));

      await relay.tick();
      expect(emitted()).toEqual(['a1', 'b1']);

      await relay.tick(); // paused
      expect(find).toHaveBeenCalledTimes(1);
    });

    it('unclassified error: parks the row when it reaches the attempt limit (20)', async () => {
      find.mockResolvedValueOnce([message('e1', { attempts: 19 })]);
      kafka.emit.mockReturnValue(throwError(() => new Error('something odd')));

      await relay.publishPending();

      expect(repo.update).toHaveBeenCalledWith(
        { eventId: 'e1' },
        { attempts: 20, lastError: expect.stringContaining('something odd'), parkedAt: expect.any(Date) },
      );
    });
  });

  describe('single active relay (advisory lock)', () => {
    it('publishes while holding the transaction-scoped lock, then releases it', async () => {
      await relay.tick();

      expect(runner.startTransaction).toHaveBeenCalled();
      expect(runner.query).toHaveBeenCalledWith('SELECT pg_try_advisory_xact_lock($1) AS acquired', [
        OUTBOX_RELAY_LOCK_ID,
      ]);
      expect(find).toHaveBeenCalledTimes(1);
      expect(runner.rollbackTransaction).toHaveBeenCalled();
      expect(runner.release).toHaveBeenCalled();
    });

    it('skips the cycle when another instance holds the lock', async () => {
      lockAcquired(false);

      await relay.tick();

      expect(find).not.toHaveBeenCalled();
      expect(kafka.emit).not.toHaveBeenCalled();
      expect(runner.rollbackTransaction).toHaveBeenCalled();
      expect(runner.release).toHaveBeenCalled();
    });

    it('releases the lock and the connection even when the cycle fails', async () => {
      find.mockRejectedValue(new Error('db down'));

      await relay.tick(); // the error is logged, not thrown

      expect(runner.rollbackTransaction).toHaveBeenCalled();
      expect(runner.release).toHaveBeenCalled();
    });

    it('after a skipped cycle, the next tick can run', async () => {
      lockAcquired(false);
      await relay.tick();

      lockAcquired(true);
      await relay.tick();

      expect(find).toHaveBeenCalledTimes(1);
    });
  });
});
