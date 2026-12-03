import { z } from 'zod';
import { PongStatus } from '../../pong-status.js';

export const pongIdSchema = z.uuid();

export const listPongsQuerySchema = z.object({
  status: z.enum([PongStatus.PendingValidation, PongStatus.Validated]).optional(),
});
export type ListPongsQuery = z.infer<typeof listPongsQuerySchema>;

export const validatePongSchema = z.object({
  validatedBy: z.string().trim().min(1).max(255),
});
export type ValidatePong = z.infer<typeof validatePongSchema>;