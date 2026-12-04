import { of, throwError } from 'rxjs';
import type { OutboxMessage } from './outbox-message.entity.js';
import { OutboxRelay } from './outbox.relay.js';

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
  let relay: OutboxRelay;

  beforeEach(() => {
    vi.resetAllMocks();
    relay = new OutboxRelay(repo as never, kafka as never);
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
    relay.publishPendingNow(); // arrives mid-cycle: must neither run in parallel nor be lost
    expect(repo.find).toHaveBeenCalledTimes(1);

    release();
    await first;
    expect(repo.find).toHaveBeenCalledTimes(2);
  });
});