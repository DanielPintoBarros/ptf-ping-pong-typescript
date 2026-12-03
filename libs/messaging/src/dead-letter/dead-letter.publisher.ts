import { deadLetterTopic } from '@app/contracts';
import { Inject, Injectable, Logger } from '@nestjs/common';
import type { ClientKafkaProxy, KafkaContext } from '@nestjs/microservices';
import { lastValueFrom } from 'rxjs';
import { KAFKA_PRODUCER } from '../kafka-options.js';

/**
 * Messages that will NEVER succeed (payload outside the contract) go to `<topic>.dlq`.
 * That way the consumer moves on instead of blocking the partition by retrying forever.
 */
@Injectable()
export class DeadLetterPublisher {
  private readonly logger = new Logger(DeadLetterPublisher.name);

  constructor(@Inject(KAFKA_PRODUCER) private readonly kafka: ClientKafkaProxy) {}

  async publish(context: KafkaContext, reason: string): Promise<void> {
    const message = context.getMessage();
    const topic = deadLetterTopic(context.getTopic());

    await lastValueFrom(
      this.kafka.emit(topic, {
        key: message.key,
        value: message.value,
        headers: {
          'dlq-reason': reason.slice(0, 1000),
          'dlq-original-topic': context.getTopic(),
          'dlq-original-partition': String(context.getPartition()),
          'dlq-original-offset': message.offset,
        },
      }),
    );
    this.logger.warn(`Message at offset ${message.offset} sent to ${topic}: ${reason}`);
  }
}