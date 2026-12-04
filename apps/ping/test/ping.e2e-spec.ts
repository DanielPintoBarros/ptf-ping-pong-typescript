import { pongValidatedV1, Topics } from '@app/contracts';
import type { INestApplication } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { getDataSourceToken } from '@nestjs/typeorm';
import { randomUUID } from 'node:crypto';
import request from 'supertest';
import type { App } from 'supertest/types.js';
import type { DataSource } from 'typeorm';
import { KafkaTestClient, waitFor } from '../../../test/support/kafka-test-client.js';
import { PingAppModule } from '../src/ping-app.module.js';
import { setupPingApp } from '../src/setup-app.js';

/**
 * Requires the infra to be running: docker compose up -d
 * Tests the ping service in isolation: the "pong" here is the test itself publishing to Kafka.
 */
describe('ping (e2e)', () => {
  let app: INestApplication<App>;
  let kafka: KafkaTestClient;

  beforeAll(async () => {
    process.env.PING_KAFKA_GROUP_ID = 'ping-e2e'; // doesn't compete for partitions with a ping running in dev

    const moduleRef = await Test.createTestingModule({ imports: [PingAppModule] }).compile();
    app = moduleRef.createNestApplication();
    setupPingApp(app);
    await app.init();
    await app.startAllMicroservices();

    kafka = new KafkaTestClient();
    await kafka.collect(Topics.PingEvents, `${Topics.PongEvents}.dlq`);
  });

  afterAll(async () => {
    await kafka?.close();
    await app?.close();
  });

  it('POST /pings is idempotent and publishes exactly one PingRequested', async () => {
    const key = `e2e-${randomUUID()}`;

    const first = await request(app.getHttpServer())
      .post('/pings')
      .set('Idempotency-Key', key)
      .send({ message: 'hello kafka' })
      .expect(202);
    const second = await request(app.getHttpServer())
      .post('/pings')
      .set('Idempotency-Key', key)
      .send({ message: 'hello kafka' })
      .expect(202);

    expect(second.body.id).toBe(first.body.id);
    expect(second.headers['idempotent-replayed']).toBe('true');

    const pingId: string = first.body.id;
    const published = await waitFor(() => kafka.received.find((m) => m.key === pingId));
    expect(published.value).toMatchObject({ type: 'PingRequested', payload: { pingId, message: 'hello kafka' } });
    expect(published.headers['event-type']).toBe('PingRequested');

    await new Promise((resolve) => setTimeout(resolve, 1500)); // gives a possible duplicate time to show up
    expect(kafka.received.filter((m) => m.key === pingId)).toHaveLength(1);
  });

  it('reacts to PongValidated, and the same event repeated has no effect', async () => {
    const created = await request(app.getHttpServer())
      .post('/pings')
      .set('Idempotency-Key', `e2e-${randomUUID()}`)
      .send({ message: 'valide-me' })
      .expect(202);
    const pingId: string = created.body.id;

    const event = pongValidatedV1({
      pongId: randomUUID(),
      pingId,
      validatedBy: 'e2e',
      validatedAt: new Date().toISOString(),
    });
    await kafka.produce(Topics.PongEvents, event, pingId);
    await kafka.produce(Topics.PongEvents, event, pingId); // duplicated on purpose

    const validated = await waitFor(async () => {
      const res = await request(app.getHttpServer()).get(`/pings/${pingId}`).expect(200);
      return res.body.status === 'VALIDATED' ? res.body : null;
    });
    expect(validated.validatedBy).toBe('e2e');

    const dataSource = app.get<DataSource>(getDataSourceToken());
    const rows = await dataSource.query('SELECT count(*)::int AS n FROM processed_events WHERE event_id = $1', [
      event.eventId,
    ]);
    expect(rows[0].n).toBe(1);
  });

  it('a PongValidated that breaks the contract goes to pong.events.dlq', async () => {
    const marker = randomUUID();
    await kafka.produce(Topics.PongEvents, { type: 'PongValidated', version: 1, marker }, marker);

    const dead = await waitFor(() => kafka.received.find((m) => m.topic === 'pong.events.dlq' && m.key === marker));
    expect(dead.headers['dlq-original-topic']).toBe(Topics.PongEvents);
    expect(dead.headers['dlq-reason']).toContain('eventId');
  });

  it('a PongValidated with a version this service does not support goes to pong.events.dlq', async () => {
    const marker = randomUUID();
    await kafka.produce(Topics.PongEvents, { type: 'PongValidated', version: 99, marker }, marker);

    const dead = await waitFor(() => kafka.received.find((m) => m.topic === 'pong.events.dlq' && m.key === marker));
    expect(dead.headers['dlq-reason']).toBe('Unsupported version 99 of PongValidated (supported: 1)');
  });

  it('validates HTTP input', async () => {
    await request(app.getHttpServer()).post('/pings').send({ message: 'no key' }).expect(400);
    await request(app.getHttpServer())
      .post('/pings')
      .set('Idempotency-Key', `e2e-${randomUUID()}`)
      .send({ message: '' })
      .expect(400);
    await request(app.getHttpServer()).get('/pings/not-a-uuid').expect(400);
    await request(app.getHttpServer()).get(`/pings/${randomUUID()}`).expect(404);
  });

  it('GET /pings lists newest first and filters by status', async () => {
    const post = (message: string) =>
      request(app.getHttpServer())
        .post('/pings')
        .set('Idempotency-Key', `e2e-${randomUUID()}`)
        .send({ message })
        .expect(202);
    const older = (await post('first')).body;
    const newer = (await post('second')).body;

    const all = await request(app.getHttpServer()).get('/pings').expect(200);
    const ids: string[] = all.body.map((p: { id: string }) => p.id);
    expect(ids.indexOf(newer.id)).toBeLessThan(ids.indexOf(older.id));

    const requested = await request(app.getHttpServer()).get('/pings?status=REQUESTED').expect(200);
    expect(requested.body.every((p: { status: string }) => p.status === 'REQUESTED')).toBe(true);
    expect(requested.body.map((p: { id: string }) => p.id)).toContain(newer.id);

    const validated = await request(app.getHttpServer()).get('/pings?status=VALIDATED').expect(200);
    expect(validated.body.map((p: { id: string }) => p.id)).not.toContain(newer.id);

    await request(app.getHttpServer()).get('/pings?status=ANYTHING').expect(400);
  });
});