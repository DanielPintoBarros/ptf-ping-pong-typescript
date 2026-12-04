import { pingRequestedV1, Topics } from '@app/contracts';
import type { INestApplication } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { randomUUID } from 'node:crypto';
import request from 'supertest';
import type { App } from 'supertest/types.js';
import { KafkaTestClient, waitFor } from '../../../test/support/kafka-test-client.js';
import { PongAppModule } from '../src/pong-app.module.js';
import { setupPongApp } from '../src/setup-app.js';

/**
 * Requires the infra to be running: docker compose up -d
 * Tests the pong service in isolation: the "ping" here is the test itself publishing to Kafka.
 */
describe('pong (e2e)', () => {
  let app: INestApplication<App>;
  let kafka: KafkaTestClient;

  beforeAll(async () => {
    process.env.PONG_KAFKA_GROUP_ID = 'pong-e2e';

    const moduleRef = await Test.createTestingModule({ imports: [PongAppModule] }).compile();
    app = moduleRef.createNestApplication();
    setupPongApp(app);
    await app.init();
    await app.startAllMicroservices();

    kafka = new KafkaTestClient();
    await kafka.collect(Topics.PongEvents, `${Topics.PingEvents}.dlq`);
  });

  afterAll(async () => {
    await kafka?.close();
    await app?.close();
  });

  const findPongByPing = async (pingId: string) => {
    const res = await request(app.getHttpServer()).get('/pongs').expect(200);
    return (res.body as Array<{ id: string; pingId: string }>).find((p) => p.pingId === pingId);
  };

  it('a duplicate PingRequested creates a single pending pong', async () => {
    const event = pingRequestedV1({ pingId: randomUUID(), message: 'hello pong' });
    await kafka.produce(Topics.PingEvents, event, event.aggregateId);
    await kafka.produce(Topics.PingEvents, event, event.aggregateId);

    const pong = await waitFor(() => findPongByPing(event.payload.pingId));
    expect(pong).toMatchObject({ status: 'PENDING_VALIDATION', message: 'hello pong' });

    const pending = await request(app.getHttpServer()).get('/pongs?status=PENDING_VALIDATION').expect(200);
    expect(pending.body.filter((p: { pingId: string }) => p.pingId === event.payload.pingId)).toHaveLength(1);
  });

  it('validating twice emits a single PongValidated', async () => {
    const event = pingRequestedV1({ pingId: randomUUID(), message: 'valide-me' });
    await kafka.produce(Topics.PingEvents, event, event.aggregateId);
    const pong = await waitFor(() => findPongByPing(event.payload.pingId));

    const first = await request(app.getHttpServer())
      .post(`/pongs/${pong.id}/validate`)
      .send({ validatedBy: 'e2e' })
      .expect(200);
    const second = await request(app.getHttpServer())
      .post(`/pongs/${pong.id}/validate`)
      .send({ validatedBy: 'e2e' })
      .expect(200);

    expect(first.body.status).toBe('VALIDATED');
    expect(first.headers['idempotent-replayed']).toBeUndefined();
    expect(second.headers['idempotent-replayed']).toBe('true');

    const pingId = event.payload.pingId;
    const published = await waitFor(() => kafka.received.find((m) => m.topic === Topics.PongEvents && m.key === pingId));
    expect(published.value).toMatchObject({ type: 'PongValidated', payload: { pongId: pong.id, pingId, validatedBy: 'e2e' } });

    await new Promise((resolve) => setTimeout(resolve, 1500));
    expect(kafka.received.filter((m) => m.topic === Topics.PongEvents && m.key === pingId)).toHaveLength(1);
  });

  it('a message that is not JSON goes to ping.events.dlq', async () => {
    const marker = randomUUID();
    await kafka.produce(Topics.PingEvents, 'this-is-not-json', marker);

    const dead = await waitFor(() => kafka.received.find((m) => m.topic === 'ping.events.dlq' && m.key === marker));
    expect(dead.value).toBe('this-is-not-json');
    expect(dead.headers['dlq-reason']).toBe('Message has no "type" field');
  });

  it('a PingRequested with a version this service does not support goes to ping.events.dlq', async () => {
    const marker = randomUUID();
    await kafka.produce(Topics.PingEvents, { type: 'PingRequested', version: 99, marker }, marker);

    const dead = await waitFor(() => kafka.received.find((m) => m.topic === 'ping.events.dlq' && m.key === marker));
    expect(dead.headers['dlq-reason']).toBe('Unsupported version 99 of PingRequested (supported: 1)');
  });

  it('validates HTTP input', async () => {
    await request(app.getHttpServer()).get('/pongs?status=ANYTHING').expect(400);
    await request(app.getHttpServer()).post(`/pongs/${randomUUID()}/validate`).send({}).expect(400);
    await request(app.getHttpServer()).post(`/pongs/${randomUUID()}/validate`).send({ validatedBy: 'x' }).expect(404);
  });
});