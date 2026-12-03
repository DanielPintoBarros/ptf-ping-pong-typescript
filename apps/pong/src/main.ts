import { ConfigService } from '@nestjs/config';
import { NestFactory } from '@nestjs/core';
import type { PongEnv } from './config/env.schema.js';
import { PongAppModule } from './pong-app.module.js';
import { setupPongApp } from './setup-app.js';

async function bootstrap() {
  const app = await NestFactory.create(PongAppModule);
  setupPongApp(app);

  const config = app.get<ConfigService<PongEnv, true>>(ConfigService);
  await app.listen(config.get('PONG_PORT', { infer: true }));
  await app.startAllMicroservices();
}
await bootstrap();