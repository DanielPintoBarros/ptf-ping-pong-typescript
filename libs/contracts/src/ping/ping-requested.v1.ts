import { z } from 'zod';
import { createEvent, eventSchema } from '../event-envelope.js';

export const PING_REQUESTED = 'PingRequested';

export const pingRequestedV1Schema = eventSchema(
  PING_REQUESTED,
  1,
  z.object({
    pingId: z.uuid(),
    message: z.string(),
  }),
);

export type PingRequestedV1 = z.infer<typeof pingRequestedV1Schema>;

export const pingRequestedV1 = (payload: PingRequestedV1['payload']): PingRequestedV1 =>
  createEvent(PING_REQUESTED, 1, payload.pingId, payload) as PingRequestedV1;