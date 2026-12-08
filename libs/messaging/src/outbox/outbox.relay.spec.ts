import { of, throwError } from 'rxjs';
import type { OutboxMessage } from './outbox-message.entity.js';
import { OUTBOX_RELAY_LOCK_ID, OutboxRelay } from './outbox.relay.js';

const message = (eventId: string): OutboxMessage =>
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
  }) as OutboxMessage;

describe('OutboxRelay', () => {
  const repo = { find: vi.fn(), update: vi.fn(), increment: vi.fn() };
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

  beforeEach(() => {
    vi.resetAllMocks();
    dataSource.createQueryRunner.mockReturnValue(runner);
    lockAcquired(true);
    relay = new OutboxRelay(repo as never, kafka as never, dataSource as never);
  });

  it('publishes pending rows with key, value and headers, and marks them as published', async () => {
    repo.find.mockResolvedValue([message('e1'), message('e2')]);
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

  it('stops at the first error to preserve ordering and counts the attempt', async () => {
    repo.find.mockResolvedValue([message('e1'), message('e2')]);
    kafka.emit.mockReturnValueOnce(throwError(() => new Error('broker down'))).mockReturnValue(of(undefined));

    await expect(relay.publishPending()).resolves.toBe(0);

    expect(kafka.emit).toHaveBeenCalledTimes(1);
    expect(repo.increment).toHaveBeenCalledWith({ eventId: 'e1' }, 'attempts', 1);
    expect(repo.update).not.toHaveBeenCalled();
    expect(repo.find).toHaveBeenCalledTimes(1); // doesn't re-read the table: the retry waits for the next tick
  });

  it('drains the backlog in batches until a partial batch comes back', async () => {
    repo.find
      .mockResolvedValueOnce([message('e1'), message('e2')])
      .mockResolvedValueOnce([message('e3'), message('e4')])
      .mockResolvedValueOnce([message('e5')]);
    kafka.emit.mockReturnValue(of(undefined));

    await expect(relay.publishPending(2)).resolves.toBe(5);

    expect(repo.find).toHaveBeenCalledTimes(3);
    expect(repo.update).toHaveBeenCalledTimes(5);
  });

  it('with an exactly full batch, reads once more and stops on the empty result', async () => {
    repo.find.mockResolvedValueOnce([message('e1'), message('e2')]).mockResolvedValueOnce([]);
    kafka.emit.mockReturnValue(of(undefined));

    await expect(relay.publishPending(2)).resolves.toBe(2);

    expect(repo.find).toHaveBeenCalledTimes(2);
  });

  it('a publish request during a cycle does not overlap it: runs another cycle when it ends', async () => {
    let release!: () => void;
    repo.find.mockReturnValueOnce(new Promise((resolve) => (release = () => resolve([])))).mockResolvedValue([]);

    const first = relay.tick();
    await vi.waitFor(() => expect(repo.find).toHaveBeenCalledTimes(1)); // cycle is now publishing
    relay.publishPendingNow(); // arrives mid-cycle: must neither run in parallel nor be lost
    expect(repo.find).toHaveBeenCalledTimes(1);

    release();
    await first;
    expect(repo.find).toHaveBeenCalledTimes(2);
  });

  describe('single active relay (advisory lock)', () => {
    it('publishes while holding the transaction-scoped lock, then releases it', async () => {
      repo.find.mockResolvedValue([]);

      await relay.tick();

      expect(runner.startTransaction).toHaveBeenCalled();
      expect(runner.query).toHaveBeenCalledWith('SELECT pg_try_advisory_xact_lock($1) AS acquired', [
        OUTBOX_RELAY_LOCK_ID,
      ]);
      expect(repo.find).toHaveBeenCalledTimes(1);
      expect(runner.rollbackTransaction).toHaveBeenCalled();
      expect(runner.release).toHaveBeenCalled();
    });

    it('skips the cycle when another instance holds the lock', async () => {
      lockAcquired(false);

      await relay.tick();

      expect(repo.find).not.toHaveBeenCalled();
      expect(kafka.emit).not.toHaveBeenCalled();
      expect(runner.rollbackTransaction).toHaveBeenCalled();
      expect(runner.release).toHaveBeenCalled();
    });

    it('releases the lock and the connection even when the cycle fails', async () => {
      repo.find.mockRejectedValue(new Error('db down'));

      await relay.tick(); // the error is logged, not thrown

      expect(runner.rollbackTransaction).toHaveBeenCalled();
      expect(runner.release).toHaveBeenCalled();
    });

    it('after a skipped cycle, the next tick can run', async () => {
      lockAcquired(false);
      await relay.tick();

      lockAcquired(true);
      repo.find.mockResolvedValue([]);
      await relay.tick();

      expect(repo.find).toHaveBeenCalledTimes(1);
    });
  });
});