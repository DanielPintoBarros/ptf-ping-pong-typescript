import type { EventEnvelope } from '@app/contracts';
import { Injectable } from '@nestjs/common';
import { InjectDataSource } from '@nestjs/typeorm';
import { DataSource, type EntityManager } from 'typeorm';

/**
 * Runs `handler` at most once per eventId.
 * The inbox record and the handler's effect go into the SAME transaction:
 * either both happen or neither does (and Kafka redelivers the message).
 * Returns false when the event had already been processed.
 */
@Injectable()
export class InboxService {
  constructor(@InjectDataSource() private readonly dataSource: DataSource) {}


  async runOnce(
    event: Pick<EventEnvelope, 'eventId' | 'type'>,
    handler: (manager: EntityManager) => Promise<void>,
  ): Promise<boolean> {
    return this.dataSource.transaction(async (manager) => {
      const inserted: unknown[] = await manager.query(
        `INSERT INTO processed_events (event_id, event_type)
         VALUES ($1, $2)
         ON CONFLICT (event_id) DO NOTHING
         RETURNING event_id`,
        [event.eventId, event.type],
      );
      if (inserted.length === 0) return false;

      await handler(manager);
      return true;
    });
  }
}