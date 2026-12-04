import { pingRequestedV1 } from '@app/contracts';
import { randomUUID } from 'node:crypto';
import { OutboxMessage } from './outbox-message.entity.js';
import { OutboxService } from './outbox.service.js';

describe('OutboxService', () => {
  it('writes the event with the transaction manager, using aggregateId as the key', async () => {
    const manager = { insert: vi.fn() };
    const event = pingRequestedV1({ pingId: randomUUID(), message: 'hi' });

    await new OutboxService({} as never).add(manager as never, 'ping.events', event);

    expect(manager.insert).toHaveBeenCalledWith(OutboxMessage, {
      eventId: event.eventId,
      topic: 'ping.events',
      messageKey: event.aggregateId,
      eventType: 'PingRequested',
      payload: event,
    });
  });

  it('publishPendingNow asks the relay to publish', () => {
    const relay = { publishPendingNow: vi.fn() };

    new OutboxService(relay as never).publishPendingNow();

    expect(relay.publishPendingNow).toHaveBeenCalledOnce();
  });
});