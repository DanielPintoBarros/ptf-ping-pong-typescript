import { randomUUID } from 'node:crypto';
import { type Consumer, Kafka, logLevel, Partitioners, type Producer } from 'kafkajs';

export interface ReceivedMessage {
  topic: string;
  key: string | null;
  value: unknown;
  headers: Record<string, string>;
}

/**
 * Test-only Kafka client: publishes messages "from outside" and collects what the services publish.
 * Each collector uses a throwaway consumer group reading from the start of the topic.
 */
export class KafkaTestClient {
  private readonly kafka = new Kafka({
    clientId: 'e2e',
    brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
    logLevel: logLevel.NOTHING,
  });
  private producer?: Producer;
  private readonly consumers: Consumer[] = [];
  readonly received: ReceivedMessage[] = [];

  async produce(topic: string, value: unknown, key?: string): Promise<void> {
    if (!this.producer) {
      this.producer = this.kafka.producer({ createPartitioner: Partitioners.DefaultPartitioner });
      await this.producer.connect();
    }
    await this.producer.send({
      topic,
      messages: [{ key, value: typeof value === 'string' ? value : JSON.stringify(value) }],
    });
  }

  async collect(...topics: string[]): Promise<void> {
    const consumer = this.kafka.consumer({ groupId: `e2e-${randomUUID()}` });
    await consumer.connect();
    await consumer.subscribe({ topics, fromBeginning: true });
    await consumer.run({
      eachMessage: async ({ topic, message }) => {
        const raw = message.value?.toString() ?? '';
        let value: unknown = raw;
        try {
          value = JSON.parse(raw);
        } catch {
          // not JSON: keep it as a string
        }
        const headers = Object.fromEntries(
          Object.entries(message.headers ?? {}).map(([name, header]) => [name, String(header)]),
        );
        this.received.push({ topic, key: message.key?.toString() ?? null, value, headers });
      },
    });
    this.consumers.push(consumer);
  }

  async close(): Promise<void> {
    await Promise.all(this.consumers.map((consumer) => consumer.disconnect()));
    await this.producer?.disconnect();
  }
}

/** Repeats `check` until it returns something truthy or the time runs out. */
export async function waitFor<T>(check: () => T | Promise<T>, timeoutMs = 20_000, intervalMs = 250): Promise<NonNullable<T>> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const result = await check();
    if (result) return result as NonNullable<T>;
    if (Date.now() > deadline) throw new Error(`waitFor: condition not met within ${timeoutMs} ms`);
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
}