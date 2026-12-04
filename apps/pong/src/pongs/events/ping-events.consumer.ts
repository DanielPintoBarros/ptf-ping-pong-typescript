import { PING_REQUESTED, pingRequestedV1Schema, Topics } from '@app/contracts';
import { EventDispatcher, type EventHandlers, on } from '@app/messaging';
import { Controller } from '@nestjs/common';
import { Ctx, EventPattern, type KafkaContext, Payload } from '@nestjs/microservices';
import { PongsService } from '../pongs.service.js';

/**
 * Kafka entry point of the pongs domain: listens to the ping.events topic.
 * Routing by (type, version), validation and the DLQ live in the EventDispatcher.
 *
 * To support a new version, add an entry to the type: `{ 1: on(v1Schema, ...), 2: on(v2Schema, ...) }`.
 * Each version's handler translates its event to what the service expects, so the domain does not deal with versions.
 */
@Controller()
export class PingEventsConsumer {
  private readonly handlers: EventHandlers = {
    [PING_REQUESTED]: {
      1: on(pingRequestedV1Schema, (event) => this.pongs.handlePingRequested(event)),
    },
  };

  constructor(
    private readonly pongs: PongsService,
    private readonly dispatcher: EventDispatcher,
  ) {}

  @EventPattern<string>(Topics.PingEvents)
  async handle(@Payload() value: unknown, @Ctx() context: KafkaContext): Promise<void> {
    await this.dispatcher.dispatch(value, context, this.handlers);
  }
}
