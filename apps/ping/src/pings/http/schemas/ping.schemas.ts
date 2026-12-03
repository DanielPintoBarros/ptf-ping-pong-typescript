import { z } from 'zod';
import { PingStatus } from '../../ping-status.js';

export const createPingSchema = z.object({
  message: z.string().trim().min(1).max(500),
});
export type CreatePing = z.infer<typeof createPingSchema>;

export const idempotencyKeySchema = z.string().trim().min(8).max(255);

export const pingIdSchema = z.uuid();

export const listPingsQuerySchema = z.object({
  status: z.enum([PingStatus.Requested, PingStatus.Validated]).optional(),
});

export type ListPingsQuery = z.infer<typeof listPingsQuerySchema>;
