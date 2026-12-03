import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { PingEventsConsumer } from './events/ping-events.consumer.js';
import { PongsController } from './http/pongs.controller.js';
import { Pong } from './pong.entity.js';
import { PongsRepository } from './pongs.repository.js';
import { PongsService } from './pongs.service.js';

@Module({
  imports: [TypeOrmModule.forFeature([Pong])],
  controllers: [PongsController, PingEventsConsumer],
  providers: [PongsService, PongsRepository],
})
export class PongsModule {}