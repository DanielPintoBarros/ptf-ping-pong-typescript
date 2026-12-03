import type { QueryRunner } from 'typeorm';

/**
 * DDL for the outbox and processed_events (inbox) tables.
 * Each service calls this in its own migration: the tables exist in each database.
 */
export async function createMessagingTables(queryRunner: QueryRunner): Promise<void> {
  await queryRunner.query(`
    CREATE TABLE outbox (
      position     bigserial    PRIMARY KEY,
      event_id     uuid         NOT NULL UNIQUE,
      topic        varchar(255) NOT NULL,
      message_key  varchar(255) NOT NULL,
      event_type   varchar(100) NOT NULL,
      payload      jsonb        NOT NULL,
      attempts     int          NOT NULL DEFAULT 0,
      created_at   timestamptz  NOT NULL DEFAULT now(),
      published_at timestamptz
    )`);
  await queryRunner.query(`CREATE INDEX outbox_pending_idx ON outbox (position) WHERE published_at IS NULL`);

  await queryRunner.query(`
    CREATE TABLE processed_events (
      event_id     uuid         PRIMARY KEY,
      event_type   varchar(100) NOT NULL,
      processed_at timestamptz  NOT NULL DEFAULT now()
    )`);
}

export async function dropMessagingTables(queryRunner: QueryRunner): Promise<void> {
  await queryRunner.query(`DROP TABLE processed_events`);
  await queryRunner.query(`DROP TABLE outbox`);
}