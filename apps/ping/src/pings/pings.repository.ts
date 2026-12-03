import { Injectable } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { type EntityManager, Repository } from 'typeorm';
import { PingStatus } from './ping-status.js';
import { Ping } from './ping.entity.js';

@Injectable()
export class PingsRepository {
  constructor(@InjectRepository(Ping) private readonly pings: Repository<Ping>) {}

  findById(id: string): Promise<Ping | null> {
    return this.pings.findOneBy({ id });
  }

  findByIdempotencyKey(idempotencyKey: string): Promise<Ping | null> {
    return this.pings.findOneBy({ idempotencyKey });
  }

  list(status?: PingStatus): Promise<Ping[]> {
      return this.pings.find({
        where: status ? { status } : {},
        order: { createdAt: 'DESC' },
        take: 100,
      });
    }

  /** Takes the transaction manager: the INSERT and the outbox row are committed together. */
  async insert(manager: EntityManager, ping: Pick<Ping, 'id' | 'idempotencyKey' | 'message' | 'status'>): Promise<void> {
    await manager.insert(Ping, ping);
  }

  /**
   * Conditional UPDATE: only moves out of REQUESTED. Repeating changes nothing (affected = 0).
   * Returns true when the ping changed state.
   */
  async markValidated(manager: EntityManager, id: string, validatedBy: string, validatedAt: Date): Promise<boolean> {
    const result = await manager.update(
      Ping,
      { id, status: PingStatus.Requested },
      { status: PingStatus.Validated, validatedBy, validatedAt },
    );
    return (result.affected ?? 0) > 0;
  }
}