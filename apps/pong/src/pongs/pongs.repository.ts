import { Injectable } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { type EntityManager, Repository } from 'typeorm';
import { PongStatus } from './pong-status.js';
import { Pong } from './pong.entity.js';

@Injectable()
export class PongsRepository {
  constructor(@InjectRepository(Pong) private readonly pongs: Repository<Pong>) {}

  findById(id: string): Promise<Pong | null> {
    return this.pongs.findOneBy({ id });
  }

  list(status?: PongStatus): Promise<Pong[]> {
    return this.pongs.find({
      where: status ? { status } : {},
      order: { createdAt: 'DESC' },
      take: 100,
    });
  }

  /** INSERT ... ON CONFLICT DO NOTHING: if a pong already exists for the ping, does nothing. */
  async insertIfAbsent(manager: EntityManager, pong: Pick<Pong, 'id' | 'pingId' | 'message' | 'status'>): Promise<boolean> {
    const result = await manager.createQueryBuilder().insert().into(Pong).values(pong).orIgnore().execute();
    return result.identifiers.some(Boolean);
  }

  /** Conditional UPDATE: only moves out of PENDING_VALIDATION. Returns true when it changed. */
  async markValidated(manager: EntityManager, id: string, validatedBy: string, validatedAt: Date): Promise<boolean> {
    const result = await manager.update(
      Pong,
      { id, status: PongStatus.PendingValidation },
      { status: PongStatus.Validated, validatedBy, validatedAt },
    );
    return (result.affected ?? 0) > 0;
  }
}