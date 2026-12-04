import { pongValidatedV1, Topics } from '@app/contracts';
import { NotFoundException, UnprocessableEntityException } from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import { QueryFailedError } from 'typeorm';
import { PingStatus } from './ping-status.js';
import type { Ping } from './ping.entity.js';
import { PingsService } from './pings.service.js';

const ping = (overrides: Partial<Ping> = {}): Ping =>
  ({
    id: randomUUID(),
    idempotencyKey: 'key-123456',
    message: 'hi',
    status: PingStatus.Requested,
    validatedBy: null,
    validatedAt: null,
    createdAt: new Date(),
    updatedAt: new Date(),
    ...overrides,
  }) as Ping;

describe('PingsService', () => {
  const manager = {};
  const dataSource = { transaction: vi.fn((work: (m: object) => unknown) => work(manager)) };
  const repo = { findById: vi.fn(), findByIdempotencyKey: vi.fn(), insert: vi.fn(), markValidated: vi.fn(), list: vi.fn() };
  const outbox = { add: vi.fn(), publishPendingNow: vi.fn() };
  const inbox = { runOnce: vi.fn((_event: unknown, handler: (m: object) => Promise<void>) => handler(manager).then(() => true)) };
  let service: PingsService;

  beforeEach(() => {
    vi.clearAllMocks();
    service = new PingsService(dataSource as never, repo as never, outbox as never, inbox as never);
  });

  describe('request', () => {
    it('creates the ping and writes PingRequested to the outbox in the same transaction', async () => {
      repo.findByIdempotencyKey.mockResolvedValue(null);
      repo.findById.mockImplementation(async (id: string) => ping({ id }));

      const result = await service.request('key-123456', 'hi');

      expect(result.created).toBe(true);
      expect(repo.insert).toHaveBeenCalledWith(manager, {
        id: result.ping.id,
        idempotencyKey: 'key-123456',
        message: 'hi',
        status: PingStatus.Requested,
      });
      expect(outbox.add).toHaveBeenCalledWith(
        manager,
        Topics.PingEvents,
        expect.objectContaining({ type: 'PingRequested', aggregateId: result.ping.id }),
      );
      expect(outbox.publishPendingNow).toHaveBeenCalledOnce();
    });

    it('with the same key returns the existing ping without writing anything', async () => {
      const existing = ping();
      repo.findByIdempotencyKey.mockResolvedValue(existing);

      const result = await service.request('key-123456', 'hi');

      expect(result).toEqual({ ping: existing, created: false });
      expect(dataSource.transaction).not.toHaveBeenCalled();
      expect(outbox.add).not.toHaveBeenCalled();
    });

    it('with the same key and a different message responds 422', async () => {
      repo.findByIdempotencyKey.mockResolvedValue(ping({ message: 'hi' }));

      await expect(service.request('key-123456', 'another')).rejects.toBeInstanceOf(UnprocessableEntityException);
    });

    it('race: loses on the UNIQUE constraint and returns the winning ping', async () => {
      const winner = ping();
      repo.findByIdempotencyKey.mockResolvedValueOnce(null).mockResolvedValueOnce(winner);
      const uniqueViolation = new QueryFailedError('INSERT', [], Object.assign(new Error('dup'), { code: '23505' }));
      dataSource.transaction.mockRejectedValueOnce(uniqueViolation);

      await expect(service.request('key-123456', 'hi')).resolves.toEqual({ ping: winner, created: false });
    });
  });

  it('getById throws 404 for an unknown id', async () => {
    repo.findById.mockResolvedValue(null);
    await expect(service.getById(randomUUID())).rejects.toBeInstanceOf(NotFoundException);
  });

  describe('handlePongValidated', () => {
    const event = pongValidatedV1({
      pongId: randomUUID(),
      pingId: randomUUID(),
      validatedBy: 'daniel',
      validatedAt: '2026-12-01T12:00:00.000Z',
    });

    it('marks the ping as validated inside the inbox', async () => {
      repo.markValidated.mockResolvedValue(true);

      await service.handlePongValidated(event);

      expect(inbox.runOnce).toHaveBeenCalledWith(event, expect.any(Function));
      expect(repo.markValidated).toHaveBeenCalledWith(
        manager,
        event.payload.pingId,
        'daniel',
        new Date('2026-12-01T12:00:00.000Z'),
      );
    });

    it('a duplicate event does not touch the ping', async () => {
      inbox.runOnce.mockResolvedValueOnce(false);

      await service.handlePongValidated(event);

      expect(repo.markValidated).not.toHaveBeenCalled();
    });
  });

  describe('list', () => {
    it('passes the status filter to the repository', async () => {
      const pings = [ping({ status: PingStatus.Validated })];
      repo.list.mockResolvedValue(pings);

      await expect(service.list(PingStatus.Validated)).resolves.toBe(pings);
      expect(repo.list).toHaveBeenCalledWith(PingStatus.Validated);
    });

    it('without a filter lists everything', async () => {
      repo.list.mockResolvedValue([]);

      await service.list();

      expect(repo.list).toHaveBeenCalledWith(undefined);
    });
  });
});