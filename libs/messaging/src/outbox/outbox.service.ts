import type { EventEnvelope } from '@app/contracts';
import { Injectable } from '@nestjs/common';
import type { EntityManager } from 'typeorm';
import { OutboxMessage } from './outbox-message.entity.js';

@Injectable()
export class OutboxService {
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
}