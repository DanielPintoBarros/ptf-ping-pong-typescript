import { randomUUID } from 'node:crypto';
import {
  deadLetterTopic,
  PING_REQUESTED,
  pingRequestedV1,
  pingRequestedV1Schema,
  pongValidatedV1,
  pongValidatedV1Schema,
  Topics,
} from './index.js';

describe('contracts', () => {
  it('pingRequestedV1 creates a valid event with aggregateId = pingId', () => {
    const pingId = randomUUID();
    const event = pingRequestedV1({ pingId, message: 'hello' });

    expect(event.type).toBe(PING_REQUESTED);
    expect(event.version).toBe(1);
    expect(event.aggregateId).toBe(pingId);
    expect(pingRequestedV1Schema.parse(event)).toEqual(event);
  });

  it('each event gets a new eventId', () => {
    const pingId = randomUUID();
    const a = pingRequestedV1({ pingId, message: 'x' });
    const b = pingRequestedV1({ pingId, message: 'x' });
    expect(a.eventId).not.toBe(b.eventId);
  });

  it('pongValidatedV1 uses the pingId as aggregateId', () => {
    const pingId = randomUUID();
    const event = pongValidatedV1({
      pongId: randomUUID(),
      pingId,
      validatedBy: 'daniel',
      validatedAt: new Date().toISOString(),
    });
    expect(event.aggregateId).toBe(pingId);
    expect(pongValidatedV1Schema.safeParse(event).success).toBe(true);
  });

  it('rejeita payload fora do contrato', () => {
    const result = pingRequestedV1Schema.safeParse({ type: PING_REQUESTED, payload: {} });
    expect(result.success).toBe(false);
  });

  it('rejects a different event type', () => {
    const event = pingRequestedV1({ pingId: randomUUID(), message: 'x' });
    expect(pongValidatedV1Schema.safeParse(event).success).toBe(false);
  });

  it('deadLetterTopic acrescenta .dlq', () => {
    expect(deadLetterTopic(Topics.PingEvents)).toBe('ping.events.dlq');
  });
});