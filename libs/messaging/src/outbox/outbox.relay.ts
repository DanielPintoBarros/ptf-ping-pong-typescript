import { Inject, Injectable, Logger } from '@nestjs/common';
import type { ClientKafkaProxy } from '@nestjs/microservices';
import { Interval } from '@nestjs/schedule';
import { InjectDataSource, InjectRepository } from '@nestjs/typeorm';
import { lastValueFrom } from 'rxjs';
import { DataSource, Repository } from 'typeorm';
import { KAFKA_PRODUCER } from '../kafka-options.js';
import { OutboxMessage } from './outbox-message.entity.js';
import {
  backoffDelayMs,
  classifyPublishError,
  DEFAULT_PUBLISH_FAILURE_POLICY,
  describePublishError,
  type PublishFailureKind,
  type PublishFailurePolicy,
} from './publish-failure.js';

/**
 * Id of the Postgres advisory lock that elects the single active relay (ADR-0006).
 * Advisory locks are scoped to the database, so every service can use the same id
 * as long as each one has its own database (ping_db, pong_db).
 */
export const OUTBOX_RELAY_LOCK_ID = 7001;

/**
 * A row is publishable when it is pending, not parked or discarded, its backoff has elapsed, and
 * no EARLIER row of the same aggregate (message_key) is holding it back: parked, or waiting for
 * its backoff. Earlier rows of the same aggregate that are publishable come first in the batch.
 */
const HELD_BY_EARLIER_ROW_OF_SAME_AGGREGATE = `NOT EXISTS (
  SELECT 1 FROM outbox earlier
  WHERE earlier.message_key = o.message_key
    AND earlier.position < o.position
    AND earlier.published_at IS NULL
    AND earlier.discarded_at IS NULL
    AND (earlier.parked_at IS NOT NULL OR earlier.next_attempt_at > now())
)`;

/**
 * Publishes the outbox table to Kafka, in order per aggregate. Runs right after a commit
 * (publishPendingNow) and every second as a safety net for anything left behind.
 * Only one instance per database publishes at a time: each cycle runs while holding
 * an advisory lock; replicas that don't get it skip the cycle.
 * Send failures (ADR-0012): the failed row's aggregate waits (backoff, or parked if the row can never
 * be published) while the other aggregates keep flowing; when the broker itself looks down, the
 * whole relay pauses instead.
 * Guarantee: at-least-once. If the app crashes between the send and the UPDATE,
 * the event goes out again on the next cycle; consumers deduplicate through the inbox.
 */
@Injectable()
export class OutboxRelay {
  private readonly logger = new Logger(OutboxRelay.name);
  private readonly policy: PublishFailurePolicy = DEFAULT_PUBLISH_FAILURE_POLICY;
  private running = false;
  /** A publish request that arrived while a cycle was running: runs again when it ends. */
  private publishRequested = false;
  /** After a broker-side failure, no cycle runs before this moment (epoch ms). Per process. */
  private pausedUntil = 0;

  constructor(
    @InjectRepository(OutboxMessage) private readonly outboxRepo: Repository<OutboxMessage>,
    @Inject(KAFKA_PRODUCER) private readonly kafka: ClientKafkaProxy,
    @InjectDataSource() private readonly dataSource: DataSource,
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
    if (Date.now() < this.pausedUntil) return; // backing off after a broker failure
    this.running = true;
    try {
      do {
        this.publishRequested = false;
        const acquired = await this.withRelayLock(() => this.publishPending());
        if (!acquired) return; // another instance is the active relay; it publishes these rows
      } while (this.publishRequested && Date.now() >= this.pausedUntil);
    } catch (error) {
      this.logger.error(`Outbox cycle failed: ${(error as Error).message}`);
    } finally {
      this.running = false;
    }
  }

  /**
   * Runs `work` only if this instance gets the relay lock; returns false otherwise.
   * The lock is transaction-scoped (pg_try_advisory_xact_lock) on a dedicated connection:
   * it is released by the rollback, or by Postgres if the connection dies, so it can never
   * stay behind on a pooled connection. `pg_try_` doesn't wait: replicas without the lock
   * don't hold connections while blocked.
   */
  private async withRelayLock(work: () => Promise<unknown>): Promise<boolean> {
    const runner = this.dataSource.createQueryRunner();
    try {
      await runner.connect();
      await runner.startTransaction();
      try {
        const [{ acquired }] = (await runner.query('SELECT pg_try_advisory_xact_lock($1) AS acquired', [
          OUTBOX_RELAY_LOCK_ID,
        ])) as { acquired: boolean }[];
        if (acquired) await work();
        return acquired;
      } finally {
        // Nothing is written on this connection: ending the transaction only releases the lock.
        await runner.rollbackTransaction();
      }
    } finally {
      await runner.release();
    }
  }

  /**
   * Drains the publishable rows in batches of `batchSize`, in `position` order. Stops when:
   * - the broker looks unavailable: a transient error, or two failed sends in a row. The relay pauses
   *   until the failed row's retry time, so the broker isn't hammered;
   * - a query returns nothing: nothing is publishable anymore.
   * Otherwise a failure only holds back ITS aggregate (backoff or parking): the other aggregates go out.
   */
  async publishPending(batchSize = 100): Promise<number> {
    let published = 0;
    /** The previous send failed and was not a definitive answer from the broker. */
    let previousSendFailed = false;
    try {
      while (true) {
        const batch = await this.findPublishable(batchSize);
        if (batch.length === 0) return published;

        /** Aggregates that failed in this batch: their later rows must not overtake the failed one. */
        const heldKeys = new Set<string>();
        for (const message of batch) {
          if (heldKeys.has(message.messageKey)) continue;
          try {
            await lastValueFrom(
              this.kafka.emit(message.topic, {
                key: message.messageKey,
                value: message.payload,
                headers: { 'event-type': message.eventType, 'event-id': message.eventId },
              }),
            );
          } catch (error) {
            heldKeys.add(message.messageKey);
            const failure = await this.recordFailure(message, error);
            const brokerSuspected =
              failure.retryAt !== null && (failure.kind === 'transient' || previousSendFailed);
            if (brokerSuspected) {
              this.pausedUntil = failure.retryAt!.getTime();
              this.logger.warn(`Broker looks unavailable: relay paused until ${failure.retryAt!.toISOString()}`);
              return published;
            }
            previousSendFailed = failure.kind !== 'permanent';
            continue;
          }
          previousSendFailed = false;
          await this.outboxRepo.update({ eventId: message.eventId }, { publishedAt: new Date() });
          published++;
        }
      }
    } finally {
      if (published > 0) this.logger.log(`${published} event(s) published`);
    }
  }

  private findPublishable(batchSize: number): Promise<OutboxMessage[]> {
    return this.outboxRepo
      .createQueryBuilder('o')
      .where('o.published_at IS NULL')
      .andWhere('o.parked_at IS NULL')
      .andWhere('o.discarded_at IS NULL')
      .andWhere('o.next_attempt_at <= now()')
      .andWhere(HELD_BY_EARLIER_ROW_OF_SAME_AGGREGATE)
      .orderBy('o.position', 'ASC')
      .limit(batchSize)
      .getMany();
  }

  /**
   * permanent, or unknown at the attempt limit -> parks the row (retryAt = null);
   * transient, or unknown below the limit -> schedules the retry with backoff (retryAt = when).
   */
  private async recordFailure(
    message: OutboxMessage,
    error: unknown,
  ): Promise<{ kind: PublishFailureKind; retryAt: Date | null }> {
    const kind = classifyPublishError(error);
    const attempts = message.attempts + 1;
    const lastError = describePublishError(error);
    const where = { eventId: message.eventId };

    if (kind === 'permanent' || (kind === 'unknown' && attempts >= this.policy.maxAttempts)) {
      await this.outboxRepo.update(where, { attempts, lastError, parkedAt: new Date() });
      this.logger.error(
        `PARKED event ${message.eventId} (${message.eventType}, key ${message.messageKey}) after ${attempts} ` +
          `attempt(s), ${kind} error: ${lastError}. Later events of this aggregate are held until it is ` +
          `reprocessed or discarded.`,
      );
      return { kind, retryAt: null };
    }

    const retryAt = new Date(Date.now() + backoffDelayMs(attempts, this.policy));
    await this.outboxRepo.update(where, { attempts, lastError, nextAttemptAt: retryAt });
    this.logger.error(
      `Failed to publish ${message.eventId} (${kind} error, attempt ${attempts}): ${lastError}. ` +
        `Its aggregate (key ${message.messageKey}) waits until ${retryAt.toISOString()}.`,
    );
    return { kind, retryAt };
  }
}
