import { createMessagingTables, dropMessagingTables } from '@app/messaging';
import type { MigrationInterface, QueryRunner } from 'typeorm';

export class CreatePingTables1764547200000 implements MigrationInterface {
  name = 'CreatePingTables1764547200000';

  async up(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`
      CREATE TABLE pings (
        id              uuid         PRIMARY KEY,
        idempotency_key varchar(255) NOT NULL UNIQUE,
        message         text         NOT NULL,
        status          varchar(20)  NOT NULL,
        validated_by    varchar(255),
        validated_at    timestamptz,
        created_at      timestamptz  NOT NULL DEFAULT now(),
        updated_at      timestamptz  NOT NULL DEFAULT now()
      )`);
    await createMessagingTables(queryRunner);
  }

  async down(queryRunner: QueryRunner): Promise<void> {
    await dropMessagingTables(queryRunner);
    await queryRunner.query(`DROP TABLE pings`);
  }
}