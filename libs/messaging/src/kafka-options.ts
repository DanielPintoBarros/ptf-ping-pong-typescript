import { type KafkaOptions, Transport } from '@nestjs/microservices';
import { Partitioners } from 'kafkajs';

export const KAFKA_PRODUCER = Symbol('KAFKA_PRODUCER');

export const brokersFrom = (csv: string): string[] =>
  csv
    .split(',')
    .map((broker) => broker.trim())
    .filter(Boolean);

/**
 * Producer: publish only (producerOnlyMode does not register a consumer group).
 * idempotent + maxInFlightRequests 1 = the broker discards duplicates caused by network retries.
 */
export function kafkaProducerOptions(clientId: string, brokers: string[]): KafkaOptions {
  return {
    transport: Transport.KAFKA,
    options: {
      client: { clientId, brokers },
      producerOnlyMode: true,
      producer: {
        idempotent: true,
        maxInFlightRequests: 1,
        allowAutoTopicCreation: false,
        createPartitioner: Partitioners.DefaultPartitioner,
      },
    },
  };
}

/**
 * Consumer: Nest appends "-server" to the clientId and the groupId
 * (groupId "pong" becomes the consumer group "pong-server").
 */
export function kafkaConsumerOptions(clientId: string, groupId: string, brokers: string[]): KafkaOptions {
  return {
    transport: Transport.KAFKA,
    options: {
      client: { clientId, brokers },
      consumer: { groupId, allowAutoTopicCreation: false },
      subscribe: { fromBeginning: true },
      producer: { createPartitioner: Partitioners.DefaultPartitioner },
    },
  };
}