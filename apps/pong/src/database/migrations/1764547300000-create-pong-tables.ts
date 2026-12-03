import { createMessagingTables, dropMessagingTables } from '@app/messaging';
import type { MigrationInterface, QueryRunner } from 'typeorm';

export class CreatePongTables1764547300000 implements MigrationInterface {
  name = 'CreatePongTables1764547300000';

  async up(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`
      CREATE TABLE pongs (
        id           uuid         PRIMARY KEY,
        ping_id      uuid         NOT NULL UNIQUE,
        message      text         NOT NULL,
        status       varchar(30)  NOT NULL,
        validated_by varchar(255),
        validated_at timestamptz,
        created_at   timestamptz  NOT NULL DEFAULT now(),
        updated_at   timestamptz  NOT NULL DEFAULT now()
      )`);
    await queryRunner.query(`CREATE INDEX pongs_status_created_idx ON pongs (status, created_at DESC)`);
    await createMessagingTables(queryRunner);
  }

  async down(queryRunner: QueryRunner): Promise<void> {
    await dropMessagingTables(queryRunner);
    await queryRunner.query(`DROP TABLE pongs`);
  }
}