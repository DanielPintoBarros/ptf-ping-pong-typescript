import type { EventEnvelope } from '@app/contracts';
import { Column, CreateDateColumn, Entity, Index, PrimaryGeneratedColumn } from 'typeorm';

/**
 * Outbox table: the event is written here IN THE SAME transaction as the state change.
 * The OutboxRelay reads the unpublished rows and sends them to Kafka.
 */
@Entity('outbox')
@Index('outbox_pending_idx', ['position'], { where: '"published_at" IS NULL' })
export class OutboxMessage {
  /** Publication order (bigserial). Arrives as a string because bigint does not fit in a number. */
  @PrimaryGeneratedColumn('increment', { type: 'bigint' })
  position: string;

  @Column({ name: 'event_id', type: 'uuid', unique: true })
  eventId: string;

  @Column({ type: 'varchar', length: 255 })
  topic: string;

  @Column({ name: 'message_key', type: 'varchar', length: 255 })
  messageKey: string;

  @Column({ name: 'event_type', type: 'varchar', length: 100 })
  eventType: string;

  @Column({ type: 'jsonb' })
  payload: EventEnvelope<string, object>;

  @Column({ type: 'int', default: 0 })
  attempts: number;

  @CreateDateColumn({ name: 'created_at', type: 'timestamptz' })
  createdAt: Date;

  @Column({ name: 'published_at', type: 'timestamptz', nullable: true })
  publishedAt: Date | null;
}