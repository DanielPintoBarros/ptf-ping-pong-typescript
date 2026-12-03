import { PONG_VALIDATED, pongValidatedV1Schema, Topics } from '@app/contracts';
import { DeadLetterPublisher } from '@app/messaging';
import { Controller, Logger } from '@nestjs/common';
import { Ctx, EventPattern, type KafkaContext, Payload } from '@nestjs/microservices';
import { z } from 'zod';
import { PingsService } from '../pings.service.js';

/**
 * Kafka entry point of the pings domain: listens to the pong.events topic.
 * - invalid payload → DLQ and move on (it will never succeed, retrying is pointless)
 * - unknown type → ignore (another consumer may care about it)
 * - unexpected error (e.g. database down) → throw; the offset is not committed and Kafka redelivers
 */
@Controller()
export class PongEventsConsumer {
  private readonly logger = new Logger(PongEventsConsumer.name);

  constructor(
    private readonly pings: PingsService,
    private readonly deadLetter: DeadLetterPublisher,
  ) {}

  @EventPattern<string>(Topics.PongEvents)
  async handle(@Payload() value: unknown, @Ctx() context: KafkaContext): Promise<void> {
    const type = typeof value === 'object' && value !== null ? (value as { type?: unknown }).type : undefined;
    if (typeof type !== 'string') {
      await this.deadLetter.publish(context, 'Message has no "type" field');
      return;
    }
    if (type !== PONG_VALIDATED) {
      this.logger.debug(`Ignoring event ${type}`);
      return;
    }

    const parsed = pongValidatedV1Schema.safeParse(value);
    if (!parsed.success) {
      await this.deadLetter.publish(context, z.prettifyError(parsed.error));
      return;
    }

    await this.pings.handlePongValidated(parsed.data);
  }
}