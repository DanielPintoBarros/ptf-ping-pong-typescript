import { Column, CreateDateColumn, Entity, PrimaryColumn } from 'typeorm';

/** Inbox table: one row per processed event. The PK guarantees "at most once". */
@Entity('processed_events')
export class ProcessedEvent {
  @PrimaryColumn({ name: 'event_id', type: 'uuid' })
  eventId: string;

  @Column({ name: 'event_type', type: 'varchar', length: 100 })
  eventType: string;

  @CreateDateColumn({ name: 'processed_at', type: 'timestamptz' })
  processedAt: Date;
}