import { pingRequestedV1, Topics } from '@app/contracts';
import { NotFoundException } from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import { PongStatus } from './pong-status.js';
import { Pong } from './pong.entity.js';
import { PongsService } from './pongs.service.js';

const pong = (overrides: Partial<Pong> = {}): Pong =>
  ({
    id: randomUUID(),
    pingId: randomUUID(),
    message: 'hi',
    status: PongStatus.PendingValidation,
    validatedBy: null,
    validatedAt: null,
    createdAt: new Date(),
    updatedAt: new Date(),
    ...overrides,
  }) as Pong;

describe('PongsService', () => {
  const manager = { findOneByOrFail: vi.fn() };
  const dataSource = { transaction: vi.fn((work: (m: typeof manager) => unknown) => work(manager)) };
  const repo = { findById: vi.fn(), list: vi.fn(), insertIfAbsent: vi.fn(), markValidated: vi.fn() };
  const outbox = { add: vi.fn(), publishPendingNow: vi.fn() };
  const inbox = {
    runOnce: vi.fn((_event: unknown, handler: (m: typeof manager) => Promise<void>) => handler(manager).then(() => true)),
  };
  let service: PongsService;

  beforeEach(() => {
    vi.clearAllMocks();
    service = new PongsService(dataSource as never, repo as never, outbox as never, inbox as never);
  });

  describe('handlePingRequested', () => {
    const event = pingRequestedV1({ pingId: randomUUID(), message: 'hi' });

    it('creates the pending pong inside the inbox', async () => {
      repo.insertIfAbsent.mockResolvedValue(true);

      await service.handlePingRequested(event);

      expect(inbox.runOnce).toHaveBeenCalledWith(event, expect.any(Function));
      expect(repo.insertIfAbsent).toHaveBeenCalledWith(manager, {
        id: expect.any(String),
        pingId: event.payload.pingId,
        message: 'hi',
        status: PongStatus.PendingValidation,
      });
    });

    it('a duplicate event does not create another pong', async () => {
      inbox.runOnce.mockResolvedValueOnce(false);

      await service.handlePingRequested(event);

      expect(repo.insertIfAbsent).not.toHaveBeenCalled();
    });
  });

  describe('validate', () => {
    it('validates and writes PongValidated to the outbox with aggregateId = pingId', async () => {
      const validated = pong({ status: PongStatus.Validated, validatedBy: 'daniel' });
      repo.markValidated.mockResolvedValue(true);
      manager.findOneByOrFail.mockResolvedValue(validated);
      repo.findById.mockResolvedValue(validated);

      const result = await service.validate(validated.id, 'daniel');

      expect(result).toEqual({ pong: validated, changed: true });
      expect(outbox.add).toHaveBeenCalledWith(
        manager,
        Topics.PongEvents,
        expect.objectContaining({
          type: 'PongValidated',
          aggregateId: validated.pingId,
          payload: expect.objectContaining({ pongId: validated.id, pingId: validated.pingId, validatedBy: 'daniel' }),
        }),
      );
      expect(outbox.publishPendingNow).toHaveBeenCalledOnce();
    });

    it('already validated pong: returns the current state and does NOT emit an event', async () => {
      const validated = pong({ status: PongStatus.Validated });
      repo.markValidated.mockResolvedValue(false);
      repo.findById.mockResolvedValue(validated);

      const result = await service.validate(validated.id, 'daniel');

      expect(result).toEqual({ pong: validated, changed: false });
      expect(outbox.add).not.toHaveBeenCalled();
      expect(outbox.publishPendingNow).not.toHaveBeenCalled();
    });

    it('pong inexistente responde 404', async () => {
      repo.markValidated.mockResolvedValue(false);
      repo.findById.mockResolvedValue(null);

      await expect(service.validate(randomUUID(), 'daniel')).rejects.toBeInstanceOf(NotFoundException);
    });
  });
});