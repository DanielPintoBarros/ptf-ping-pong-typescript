import type { EventEnvelope } from '@app/contracts';
import { Injectable } from '@nestjs/common';
import type { EntityManager } from 'typeorm';
import { OutboxMessage } from './outbox-message.entity.js';
import { OutboxRelay } from './outbox.relay.js';

@Injectable()
export class OutboxService {
  constructor(private readonly relay: OutboxRelay) {}

  /**
   * Writes the event using the caller's transaction EntityManager.
   * If the transaction rolls back, the event disappears too: no dual write.
   */
  async add(manager: EntityManager, topic: string, event: EventEnvelope<string, object>): Promise<void> {
    await manager.insert(OutboxMessage, {
      eventId: event.eventId,
      topic,
      messageKey: event.aggregateId,
      eventType: event.type,
      payload: event,
    });
  }

  /**
   * Publishes the pending events without waiting for the next relay tick. Does not wait for the send.
   * Call it AFTER the transaction that used `add` commits.
   */
  publishPendingNow(): void {
    this.relay.publishPendingNow();
  }
}