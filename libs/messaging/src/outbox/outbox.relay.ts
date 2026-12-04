import { Inject, Injectable, Logger } from '@nestjs/common';
import type { ClientKafkaProxy } from '@nestjs/microservices';
import { Interval } from '@nestjs/schedule';
import { InjectRepository } from '@nestjs/typeorm';
import { lastValueFrom } from 'rxjs';
import { IsNull, Repository } from 'typeorm';
import { KAFKA_PRODUCER } from '../kafka-options.js';
import { OutboxMessage } from './outbox-message.entity.js';

/**
 * Publishes the outbox table to Kafka, in order. Runs right after a commit
 * (publishPendingNow) and every second as a safety net for anything left behind.
 * Guarantee: at-least-once. If the app crashes between the send and the UPDATE,
 * the event goes out again on the next cycle; consumers deduplicate through the inbox.
 */
@Injectable()
export class OutboxRelay {
  private readonly logger = new Logger(OutboxRelay.name);
  private running = false;
  /** A publish request that arrived while a cycle was running: runs again when it ends. */
  private publishRequested = false;

  constructor(
    @InjectRepository(OutboxMessage) private readonly outboxRepo: Repository<OutboxMessage>,
    @Inject(KAFKA_PRODUCER) private readonly kafka: ClientKafkaProxy,
  ) {}

  /**
   * Starts a publish cycle without waiting for it to finish (the event is not in Kafka when this returns).
   * Call it AFTER the transaction that wrote to the outbox commits: before that, the row isn't visible yet.
   */
  publishPendingNow(): void {
    void this.tick();
  }

  @Interval('outbox-relay', 1000)
  async tick(): Promise<void> {
    if (this.running) {
      this.publishRequested = true;
      return;
    }
    this.running = true;
    try {
      do {
        this.publishRequested = false;
        await this.publishPending();
      } while (this.publishRequested);
    } catch (error) {
      this.logger.error(`Outbox cycle failed: ${(error as Error).message}`);
    } finally {
      this.running = false;
    }
  }

  /**
   * Drains the backlog in batches of `batchSize`, in order. Stops when:
   * - a send fails: the rest waits for the next tick (1 s), so the database and broker aren't hammered;
   * - a batch comes back smaller than `batchSize`: nothing is pending anymore.
   */
  async publishPending(batchSize = 100): Promise<number> {
    let published = 0;
    try {
      while (true) {
        const pending = await this.outboxRepo.find({
          where: { publishedAt: IsNull() },
          order: { position: 'ASC' },
          take: batchSize,
        });

        for (const message of pending) {
          try {
            await lastValueFrom(
              this.kafka.emit(message.topic, {
                key: message.messageKey,
                value: message.payload,
                headers: { 'event-type': message.eventType, 'event-id': message.eventId },
              }),
            );
          } catch (error) {
            await this.outboxRepo.increment({ eventId: message.eventId }, 'attempts', 1);
            this.logger.error(`Failed to publish ${message.eventId}: ${(error as Error).message}`);
            return published;
          }
          await this.outboxRepo.update({ eventId: message.eventId }, { publishedAt: new Date() });
          published++;
        }

        if (pending.length < batchSize) return published;
      }
    } finally {
      if (published > 0) this.logger.log(`${published} event(s) published`);
    }
  }
}