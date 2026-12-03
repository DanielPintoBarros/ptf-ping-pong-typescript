import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { Ping } from './ping.entity.js';
import { PingsController } from './http/pings.controller.js';
import { PongEventsConsumer } from './events/pong-events.consumer.js';
import { PingsRepository } from './pings.repository.js';
import { PingsService } from './pings.service.js';

@Module({
  imports: [TypeOrmModule.forFeature([Ping])],
  controllers: [PingsController, PongEventsConsumer],
  providers: [PingsRepository, PingsService],
})
export class PingsModule {}