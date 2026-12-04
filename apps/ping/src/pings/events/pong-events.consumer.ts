import { PONG_VALIDATED, pongValidatedV1Schema, Topics } from '@app/contracts';
import { EventDispatcher, type EventHandlers, on } from '@app/messaging';
import { Controller } from '@nestjs/common';
import { Ctx, EventPattern, type KafkaContext, Payload } from '@nestjs/microservices';
import { PingsService } from '../pings.service.js';

/**
 * Kafka entry point of the pings domain: listens to the pong.events topic.
 * Routing by (type, version), validation and the DLQ live in the EventDispatcher.
 *
 * To support a new version, add an entry to the type: `{ 1: on(v1Schema, ...), 2: on(v2Schema, ...) }`.
 * Each version's handler translates its event to what the service expects, so the domain does not deal with versions.
 */
@Controller()
export class PongEventsConsumer {
  private readonly handlers: EventHandlers = {
    [PONG_VALIDATED]: {
      1: on(pongValidatedV1Schema, (event) => this.pings.handlePongValidated(event)),
    },
  };

  constructor(
    private readonly pings: PingsService,
    private readonly dispatcher: EventDispatcher,
  ) {}

  @EventPattern<string>(Topics.PongEvents)
  async handle(@Payload() value: unknown, @Ctx() context: KafkaContext): Promise<void> {
    await this.dispatcher.dispatch(value, context, this.handlers);
  }
}
