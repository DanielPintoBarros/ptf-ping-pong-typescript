import { MessagingModule } from '@app/messaging';
import { Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { ScheduleModule } from '@nestjs/schedule';
import { TypeOrmModule } from '@nestjs/typeorm';
import { type PingEnv, pingEnvSchema } from './config/env.schema.js';
import { CreatePingTables1764547200000 } from './database/migrations/1764547200000-create-ping-tables.js';
import { AddOutboxFailureHandling1765152000000 } from './database/migrations/1765152000000-add-outbox-failure-handling.js';
import { PingsModule } from './pings/pings.module.js';

@Module({
  imports: [
    ConfigModule.forRoot({ isGlobal: true, validate: (env) => pingEnvSchema.parse(env) }),
    TypeOrmModule.forRootAsync({
      inject: [ConfigService],
      useFactory: (config: ConfigService<PingEnv, true>) => ({
        type: 'postgres',
        url: config.get('PING_DATABASE_URL', { infer: true }),
        autoLoadEntities: true,
        synchronize: false,
        migrations: [CreatePingTables1764547200000, AddOutboxFailureHandling1765152000000],
        migrationsRun: true,
      }),
    }),
    ScheduleModule.forRoot(),
    MessagingModule.forRoot({ clientId: 'ping' }),
    PingsModule,
  ],
})
export class PingAppModule {}