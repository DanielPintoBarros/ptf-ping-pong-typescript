import type { EventEnvelope } from '@app/contracts';
import { Column, CreateDateColumn, Entity, Index, PrimaryGeneratedColumn } from 'typeorm';

/**
 * Outbox table: the event is written here IN THE SAME transaction as the state change.
 * The OutboxRelay reads the unpublished rows and sends them to Kafka.
 */
@Entity('outbox')
@Index('outbox_pending_idx', ['position'], { where: '"published_at" IS NULL' })
@Index('outbox_key_pending_idx', ['messageKey', 'position'], {
  where: '"published_at" IS NULL AND "discarded_at" IS NULL',
})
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

  /** The relay ignores the row until this moment (backoff after a failed send). */
  @Column({ name: 'next_attempt_at', type: 'timestamptz', default: () => 'now()' })
  nextAttemptAt: Date;

  /** Last send error, for diagnosis. */
  @Column({ name: 'last_error', type: 'text', nullable: true })
  lastError: string | null;

  /**
   * Parked: the relay gave up on this row. It is not published, and neither are the later rows
   * with the same message_key, until someone reprocesses or discards it (ADR-0012).
   */
  @Column({ name: 'parked_at', type: 'timestamptz', nullable: true })
  parkedAt: Date | null;

  /** Discarded by a person after parking: stops holding its aggregate back. Never published. */
  @Column({ name: 'discarded_at', type: 'timestamptz', nullable: true })
  discardedAt: Date | null;
}