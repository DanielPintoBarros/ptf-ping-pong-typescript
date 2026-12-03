import { PING_REQUESTED, pingRequestedV1Schema, Topics } from '@app/contracts';
import { DeadLetterPublisher } from '@app/messaging';
import { Controller, Logger } from '@nestjs/common';
import { Ctx, EventPattern, type KafkaContext, Payload } from '@nestjs/microservices';
import { z } from 'zod';
import { PongsService } from '../pongs.service.js';

/** Kafka entry point of the pongs domain: listens to the ping.events topic. */
@Controller()
export class PingEventsConsumer {
  private readonly logger = new Logger(PingEventsConsumer.name);

  constructor(
    private readonly pongs: PongsService,
    private readonly deadLetter: DeadLetterPublisher,
  ) {}

  @EventPattern<string>(Topics.PingEvents)
  async handle(@Payload() value: unknown, @Ctx() context: KafkaContext): Promise<void> {
    const type = typeof value === 'object' && value !== null ? (value as { type?: unknown }).type : undefined;
    if (typeof type !== 'string') {
      await this.deadLetter.publish(context, 'Message has no "type" field');
      return;
    }
    if (type !== PING_REQUESTED) {
      this.logger.debug(`Ignoring event ${type}`);
      return;
    }

    const parsed = pingRequestedV1Schema.safeParse(value);
    if (!parsed.success) {
      await this.deadLetter.publish(context, z.prettifyError(parsed.error));
      return;
    }

    await this.pongs.handlePingRequested(parsed.data);
  }
}