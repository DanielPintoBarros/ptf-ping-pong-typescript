import { InboxService } from './inbox.service.js';

describe('InboxService', () => {
  const manager = { query: vi.fn() };
  const dataSource = { transaction: vi.fn((work: (m: typeof manager) => unknown) => work(manager)) };
  let inbox: InboxService;

  beforeEach(() => {
    manager.query.mockReset();
    inbox = new InboxService(dataSource as never);
  });

  it('runs the handler the first time it sees the event', async () => {
    manager.query.mockResolvedValue([{ event_id: 'e1' }]);
    const handler = vi.fn().mockResolvedValue(undefined);

    await expect(inbox.runOnce({ eventId: 'e1', type: 'PingRequested' }, handler)).resolves.toBe(true);

    expect(manager.query).toHaveBeenCalledWith(expect.stringContaining('ON CONFLICT'), ['e1', 'PingRequested']);
    expect(handler).toHaveBeenCalledWith(manager);
  });

  it('ignores an event that was already processed', async () => {
    manager.query.mockResolvedValue([]);
    const handler = vi.fn();

    await expect(inbox.runOnce({ eventId: 'e1', type: 'PingRequested' }, handler)).resolves.toBe(false);

    expect(handler).not.toHaveBeenCalled();
  });

  it('rethrows the handler error (the transaction rolls back and Kafka redelivers)', async () => {
    manager.query.mockResolvedValue([{ event_id: 'e1' }]);
    const handler = vi.fn().mockRejectedValue(new Error('database crashed'));

    await expect(inbox.runOnce({ eventId: 'e1', type: 'PingRequested' }, handler)).rejects.toThrow('database crashed');
  });
});