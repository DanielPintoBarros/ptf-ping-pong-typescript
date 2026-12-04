import { pingRequestedV1, type PongValidatedV1, Topics } from '@app/contracts';
import { InboxService, isUniqueViolation, OutboxService } from '@app/messaging';
import { Injectable, Logger, NotFoundException, UnprocessableEntityException } from '@nestjs/common';
import { InjectDataSource } from '@nestjs/typeorm';
import { randomUUID } from 'node:crypto';
import { DataSource } from 'typeorm';
import { PingStatus } from './ping-status.js';
import type { Ping } from './ping.entity.js';
import { PingsRepository } from './pings.repository.js';

export interface RequestPingResult {
  ping: Ping;
  /** false = repeat of the same Idempotency-Key; nothing new was created. */
  created: boolean;
}

@Injectable()
export class PingsService {
  private readonly logger = new Logger(PingsService.name);

  constructor(
    @InjectDataSource() private readonly dataSource: DataSource,
    private readonly pings: PingsRepository,
    private readonly outbox: OutboxService,
    private readonly inbox: InboxService,
  ) {}

  async request(idempotencyKey: string, message: string): Promise<RequestPingResult> {
    const existing = await this.pings.findByIdempotencyKey(idempotencyKey);
    if (existing) return { ping: this.assertSamePayload(existing, message), created: false };

    try {
      const id = randomUUID();
      await this.dataSource.transaction(async (manager) => {
        await this.pings.insert(manager, { id, idempotencyKey, message, status: PingStatus.Requested });
        await this.outbox.add(manager, Topics.PingEvents, pingRequestedV1({ pingId: id, message }));
      });
      this.outbox.publishPendingNow();
      return { ping: await this.getById(id), created: true };
    } catch (error) {
      // Two concurrent requests with the same key: the second one loses on the UNIQUE constraint.
      if (!isUniqueViolation(error)) throw error;
      const winner = await this.pings.findByIdempotencyKey(idempotencyKey);
      if (!winner) throw error;
      return { ping: this.assertSamePayload(winner, message), created: false };
    }
  }

  async getById(id: string): Promise<Ping> {
    const ping = await this.pings.findById(id);
    if (!ping) throw new NotFoundException(`Ping ${id} not found`);
    return ping;
  }

  list(status?: PingStatus): Promise<Ping[]> {
    return this.pings.list(status);
  }

  /** Reacts to PongValidated. Idempotent at two layers: inbox (eventId) and state (REQUESTED). */
  async handlePongValidated(event: PongValidatedV1): Promise<void> {
    const { pingId, validatedBy, validatedAt } = event.payload;

    const processed = await this.inbox.runOnce(event, async (manager) => {
      const changed = await this.pings.markValidated(manager, pingId, validatedBy, new Date(validatedAt));
      if (!changed) this.logger.warn(`Ping ${pingId} does not exist or is already validated; nothing to do`);
    });

    if (processed) this.logger.log(`Ping ${pingId} validated by ${validatedBy}`);
    else this.logger.log(`Event ${event.eventId} is a duplicate; ignored`);
  }

  /** Same key with a different payload is a client error, not a repeat. */
  private assertSamePayload(ping: Ping, message: string): Ping {
    if (ping.message !== message) {
      throw new UnprocessableEntityException('Idempotency-Key already used with a different payload');
    }
    return ping;
  }
}