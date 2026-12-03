import { brokersFrom, kafkaConsumerOptions } from '@app/messaging';
import { type INestApplication, StandardSchemaValidationPipe } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { PongEnv } from './config/env.schema.js';

/** Setup shared between main.ts and the e2e tests. */
export function setupPongApp(app: INestApplication): void {
  app.useGlobalPipes(new StandardSchemaValidationPipe());
  app.enableShutdownHooks();

  const config = app.get<ConfigService<PongEnv, true>>(ConfigService);
  app.connectMicroservice(
    kafkaConsumerOptions(
      'pong',
      config.get('PONG_KAFKA_GROUP_ID', { infer: true }),
      brokersFrom(config.get('KAFKA_BROKERS', { infer: true })),
    ),
    { inheritAppConfig: true },
  );
}