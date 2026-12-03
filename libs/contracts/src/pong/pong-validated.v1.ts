import { z } from 'zod';
import { createEvent, eventSchema } from '../event-envelope.js';

export const PONG_VALIDATED = 'PongValidated';

export const pongValidatedV1Schema = eventSchema(
  PONG_VALIDATED,
  1,
  z.object({
    pongId: z.uuid(),
    pingId: z.uuid(),
    validatedBy: z.string(),
    validatedAt: z.iso.datetime(),
  }),
);

export type PongValidatedV1 = z.infer<typeof pongValidatedV1Schema>;

export const pongValidatedV1 = (payload: PongValidatedV1['payload']): PongValidatedV1 =>
  createEvent(PONG_VALIDATED, 1, payload.pingId, payload) as PongValidatedV1;