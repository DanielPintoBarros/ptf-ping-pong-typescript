import { z } from 'zod';

/** Variables prefixed with PING_ so a single .env can serve both services. */
export const pingEnvSchema = z.object({
  PING_PORT: z.coerce.number().int().positive().default(3000),
  PING_DATABASE_URL: z.url().default('postgres://postgres:postgres@localhost:5434/ping_db'),
  PING_KAFKA_GROUP_ID: z.string().min(1).default('ping'),
  KAFKA_BROKERS: z.string().min(1).default('localhost:9092'),
});

export type PingEnv = z.infer<typeof pingEnvSchema>;