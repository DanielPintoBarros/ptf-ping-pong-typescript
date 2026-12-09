import { MessagingModule } from '@app/messaging';
import { Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { ScheduleModule } from '@nestjs/schedule';
import { TypeOrmModule } from '@nestjs/typeorm';
import { type PongEnv, pongEnvSchema } from './config/env.schema.js';
import { CreatePongTables1764547300000 } from './database/migrations/1764547300000-create-pong-tables.js';
import { AddOutboxFailureHandling1765152100000 } from './database/migrations/1765152100000-add-outbox-failure-handling.js';
import { PongsModule } from './pongs/pongs.module.js';

@Module({
  imports: [
    ConfigModule.forRoot({ isGlobal: true, validate: (env) => pongEnvSchema.parse(env) }),
    TypeOrmModule.forRootAsync({
      inject: [ConfigService],
      useFactory: (config: ConfigService<PongEnv, true>) => ({
        type: 'postgres',
        url: config.get('PONG_DATABASE_URL', { infer: true }),
        autoLoadEntities: true,
        synchronize: false,
        migrations: [CreatePongTables1764547300000, AddOutboxFailureHandling1765152100000],
        migrationsRun: true,
      }),
    }),
    ScheduleModule.forRoot(),
    MessagingModule.forRoot({ clientId: 'pong' }),
    PongsModule,
  ],
})
export class PongAppModule {}