import { type DynamicModule, Module } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { ClientsModule } from '@nestjs/microservices';
import { TypeOrmModule } from '@nestjs/typeorm';
import { EventDispatcher } from './consumer/event-dispatcher.js';
import { DeadLetterPublisher } from './dead-letter/dead-letter.publisher.js';
import { InboxService } from './inbox/inbox.service.js';
import { ProcessedEvent } from './inbox/processed-event.entity.js';
import { brokersFrom, KAFKA_PRODUCER, kafkaProducerOptions } from './kafka-options.js';
import { OutboxMessage } from './outbox/outbox-message.entity.js';
import { OutboxRelay } from './outbox/outbox.relay.js';
import { OutboxService } from './outbox/outbox.service.js';

export interface MessagingModuleOptions {
  /** Service name in Kafka (shows up in kafka-ui as the client id). */
  clientId: string;
}

/**
 * Reusable messaging infrastructure: outbox, relay, inbox, DLQ and event dispatching by (type, version).
 * Requires a global ConfigModule (KAFKA_BROKERS), TypeOrmModule.forRoot and ScheduleModule.forRoot in the app.
 */
@Module({})
export class MessagingModule {
  static forRoot(options: MessagingModuleOptions): DynamicModule {
    return {
      module: MessagingModule,
      global: true, // registered once in the root module, available to every domain
      imports: [
        TypeOrmModule.forFeature([OutboxMessage, ProcessedEvent]),
        ClientsModule.registerAsync([
          {
            name: KAFKA_PRODUCER,
            inject: [ConfigService],
            useFactory: (config: ConfigService) =>
              kafkaProducerOptions(options.clientId, brokersFrom(config.getOrThrow<string>('KAFKA_BROKERS'))),
          },
        ]),
      ],
      providers: [OutboxService, OutboxRelay, InboxService, DeadLetterPublisher, EventDispatcher],
      exports: [OutboxService, InboxService, DeadLetterPublisher, EventDispatcher],
    };
  }
}