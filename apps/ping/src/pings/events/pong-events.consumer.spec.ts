import { pongValidatedV1 } from '@app/contracts';
import { randomUUID } from 'node:crypto';
import { PongEventsConsumer } from './pong-events.consumer.js';

describe('PongEventsConsumer', () => {
  const pings = { handlePongValidated: vi.fn() };
  const deadLetter = { publish: vi.fn() };
  const context = {} as never;
  let consumer: PongEventsConsumer;

  beforeEach(() => {
    vi.clearAllMocks();
    consumer = new PongEventsConsumer(pings as never, deadLetter as never);
  });

  it('passes a valid PongValidated to the service', async () => {
    const event = pongValidatedV1({
      pongId: randomUUID(),
      pingId: randomUUID(),
      validatedBy: 'daniel',
      validatedAt: new Date().toISOString(),
    });

    await consumer.handle(event, context);

    expect(pings.handlePongValidated).toHaveBeenCalledWith(event);
    expect(deadLetter.publish).not.toHaveBeenCalled();
  });

  it('ignores types it does not know', async () => {
    await consumer.handle({ type: 'PongCreated' }, context);

    expect(pings.handlePongValidated).not.toHaveBeenCalled();
    expect(deadLetter.publish).not.toHaveBeenCalled();
  });

  it('sends a message without type to the DLQ', async () => {
    await consumer.handle('lixo', context);

    expect(deadLetter.publish).toHaveBeenCalledWith(context, 'Message has no "type" field');
  });

  it('sends a PongValidated that breaks the contract to the DLQ', async () => {
    await consumer.handle({ type: 'PongValidated', payload: {} }, context);

    expect(deadLetter.publish).toHaveBeenCalledWith(context, expect.stringContaining('eventId'));
    expect(pings.handlePongValidated).not.toHaveBeenCalled();
  });

  it('rethrows unexpected errors so Kafka redelivers', async () => {
    pings.handlePongValidated.mockRejectedValueOnce(new Error('database down'));
    const event = pongValidatedV1({
      pongId: randomUUID(),
      pingId: randomUUID(),
      validatedBy: 'daniel',
      validatedAt: new Date().toISOString(),
    });

    await expect(consumer.handle(event, context)).rejects.toThrow('database down');
  });
});