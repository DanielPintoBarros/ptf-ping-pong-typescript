import { brokersFrom, kafkaConsumerOptions } from '@app/messaging';
import { type INestApplication, StandardSchemaValidationPipe } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { PingEnv } from './config/env.schema.js';

/**
 * Setup shared between main.ts and the e2e tests.
 * Hybrid app: the same process serves HTTP and consumes from Kafka.
 */
export function setupPingApp(app: INestApplication): void {
  app.useGlobalPipes(new StandardSchemaValidationPipe());
  app.enableShutdownHooks();

  const config = app.get<ConfigService<PingEnv, true>>(ConfigService);
  app.connectMicroservice(
    kafkaConsumerOptions(
      'ping',
      config.get('PING_KAFKA_GROUP_ID', { infer: true }),
      brokersFrom(config.get('KAFKA_BROKERS', { infer: true })),
    ),
    { inheritAppConfig: true },
  );
}