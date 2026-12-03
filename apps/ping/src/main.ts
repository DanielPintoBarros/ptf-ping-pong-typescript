import { ConfigService } from '@nestjs/config';
import { NestFactory } from '@nestjs/core';
import type { PingEnv } from './config/env.schema.js';
import { PingAppModule } from './ping-app.module.js';
import { setupPingApp } from './setup-app.js';

async function bootstrap() {
  const app = await NestFactory.create(PingAppModule);
  setupPingApp(app);

  const config = app.get<ConfigService<PingEnv, true>>(ConfigService);
  // listen() first: migrations run and modules initialize before the consumer starts.
  await app.listen(config.get('PING_PORT', { infer: true }));
  await app.startAllMicroservices();
}
await bootstrap();