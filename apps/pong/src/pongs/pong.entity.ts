import { Column, CreateDateColumn, Entity, PrimaryColumn, UpdateDateColumn } from 'typeorm';
import type { PongStatus } from './pong-status.js';

@Entity('pongs')
export class Pong {
  @PrimaryColumn({ type: 'uuid' })
  id: string;

  /** UNIQUE: a second safety net. Even without the inbox, one ping never produces two pongs. */
  @Column({ name: 'ping_id', type: 'uuid', unique: true })
  pingId: string;

  @Column({ type: 'text' })
  message: string;

  @Column({ type: 'varchar', length: 30 })
  status: PongStatus;

  @Column({ name: 'validated_by', type: 'varchar', length: 255, nullable: true })
  validatedBy: string | null;

  @Column({ name: 'validated_at', type: 'timestamptz', nullable: true })
  validatedAt: Date | null;

  @CreateDateColumn({ name: 'created_at', type: 'timestamptz' })
  createdAt: Date;

  @UpdateDateColumn({ name: 'updated_at', type: 'timestamptz' })
  updatedAt: Date;
}