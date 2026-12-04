import { type PingRequestedV1, pongValidatedV1, Topics } from '@app/contracts';
import { InboxService, OutboxService } from '@app/messaging';
import { Injectable, Logger, NotFoundException } from '@nestjs/common';
import { InjectDataSource } from '@nestjs/typeorm';
import { randomUUID } from 'node:crypto';
import { DataSource } from 'typeorm';
import { PongStatus } from './pong-status.js';
import { Pong } from './pong.entity.js';
import { PongsRepository } from './pongs.repository.js';

export interface ValidatePongResult {
  pong: Pong;
  /** false = it was already validated; no new event was emitted. */
  changed: boolean;
}

@Injectable()
export class PongsService {
  private readonly logger = new Logger(PongsService.name);

  constructor(
    @InjectDataSource() private readonly dataSource: DataSource,
    private readonly pongs: PongsRepository,
    private readonly outbox: OutboxService,
    private readonly inbox: InboxService,
  ) {}

  /** Reacts to PingRequested: creates the pong awaiting validation. */
  async handlePingRequested(event: PingRequestedV1): Promise<void> {
    const { pingId, message } = event.payload;

    const processed = await this.inbox.runOnce(event, async (manager) => {
      const created = await this.pongs.insertIfAbsent(manager, {
        id: randomUUID(),
        pingId,
        message,
        status: PongStatus.PendingValidation,
      });
      if (!created) this.logger.warn(`A pong already exists for ping ${pingId}`);
    });

    if (processed) this.logger.log(`Pong created for ping ${pingId}`);
    else this.logger.log(`Event ${event.eventId} is a duplicate; ignored`);
  }

  list(status?: PongStatus): Promise<Pong[]> {
    return this.pongs.list(status);
  }

  async getById(id: string): Promise<Pong> {
    const pong = await this.pongs.findById(id);
    if (!pong) throw new NotFoundException(`Pong ${id} not found`);
    return pong;
  }

  /**
   * Validation by the user. Idempotent: the UPDATE only affects pending pongs,
   * and the event only goes to the outbox when the state actually changed.
   */
  async validate(id: string, validatedBy: string): Promise<ValidatePongResult> {
    const validatedAt = new Date();

    const changed = await this.dataSource.transaction(async (manager) => {
      const updated = await this.pongs.markValidated(manager, id, validatedBy, validatedAt);
      if (!updated) return false;

      const pong = await manager.findOneByOrFail(Pong, { id });
      await this.outbox.add(
        manager,
        Topics.PongEvents,
        pongValidatedV1({
          pongId: pong.id,
          pingId: pong.pingId,
          validatedBy,
          validatedAt: validatedAt.toISOString(),
        }),
      );
      return true;
    });
    if (changed) this.outbox.publishPendingNow();

    return { pong: await this.getById(id), changed };
  }
}