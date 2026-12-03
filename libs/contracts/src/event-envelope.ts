import { randomUUID } from 'node:crypto';
import { z } from 'zod';


export interface EventEnvelope<TType extends string = string, TPayload = unknown> {
  eventId: string;
  type: TType;
  version: number;
  occurredAt: string;
  aggregateId: string;
  payload: TPayload;
}

export function eventSchema<TType extends string, TPayload extends z.ZodType>(
  type: TType,
  version: number,
  payload: TPayload,
) {
  return z.object({
    eventId: z.uuid(),
    type: z.literal(type),
    version: z.literal(version),
    occurredAt: z.iso.datetime(),
    aggregateId: z.uuid(),
    payload,
  });
}

export function createEvent<TType extends string, TPayload>(
  type: TType,
  version: number,
  aggregateId: string,
  payload: TPayload,
): EventEnvelope<TType, TPayload> {
  return {
    eventId: randomUUID(),
    type,
    version,
    occurredAt: new Date().toISOString(),
    aggregateId,
    payload,
  };
}