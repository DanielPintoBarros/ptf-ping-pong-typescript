import { addOutboxFailureHandling, dropOutboxFailureHandling } from '@app/messaging';
import type { MigrationInterface, QueryRunner } from 'typeorm';

/** Backoff, parking and discarding of outbox rows that fail to publish (ADR-0012). */
export class AddOutboxFailureHandling1765152000000 implements MigrationInterface {
  name = 'AddOutboxFailureHandling1765152000000';

  async up(queryRunner: QueryRunner): Promise<void> {
    await addOutboxFailureHandling(queryRunner);
  }

  async down(queryRunner: QueryRunner): Promise<void> {
    await dropOutboxFailureHandling(queryRunner);
  }
}
