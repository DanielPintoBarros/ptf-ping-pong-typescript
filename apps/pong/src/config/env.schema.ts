import { z } from 'zod';

/** Variables prefixed with PONG_ so a single .env can serve both services. */
export const pongEnvSchema = z.object({
  PONG_PORT: z.coerce.number().int().positive().default(3001),
  PONG_DATABASE_URL: z.url().default('postgres://postgres:postgres@localhost:5434/pong_db'),
  PONG_KAFKA_GROUP_ID: z.string().min(1).default('pong'),
  KAFKA_BROKERS: z.string().min(1).default('localhost:9092'),
});

export type PongEnv = z.infer<typeof pongEnvSchema>;