import { pingRequestedV1 } from '@app/contracts';
import { EventDispatcher } from '@app/messaging';
import { randomUUID } from 'node:crypto';
import { PingEventsConsumer } from './ping-events.consumer.js';

describe('PingEventsConsumer', () => {
  const pongs = { handlePingRequested: vi.fn() };
  const deadLetter = { publish: vi.fn() };
  const context = {} as never;
  let consumer: PingEventsConsumer;

  beforeEach(() => {
    vi.clearAllMocks();
    consumer = new PingEventsConsumer(pongs as never, new EventDispatcher(deadLetter as never));
  });

  it('passes a valid PingRequested to the service', async () => {
    const event = pingRequestedV1({ pingId: randomUUID(), message: 'hi' });

    await consumer.handle(event, context);

    expect(pongs.handlePingRequested).toHaveBeenCalledWith(event);
  });

  it('ignores types it does not know', async () => {
    await consumer.handle({ type: 'PingCancelled' }, context);

    expect(pongs.handlePingRequested).not.toHaveBeenCalled();
    expect(deadLetter.publish).not.toHaveBeenCalled();
  });

  it('sends a message that is not an object to the DLQ', async () => {
    await consumer.handle('this-is-not-json', context);

    expect(deadLetter.publish).toHaveBeenCalledWith(context, 'Message has no "type" field');
  });

  it('sends a PingRequested that breaks the contract to the DLQ', async () => {
    await consumer.handle({ type: 'PingRequested', version: 1, eventId: 'x' }, context);

    expect(deadLetter.publish).toHaveBeenCalledOnce();
    expect(pongs.handlePingRequested).not.toHaveBeenCalled();
  });

  it('sends a PingRequested with a version it does not support to the DLQ', async () => {
    const event = pingRequestedV1({ pingId: randomUUID(), message: 'hi' });

    await consumer.handle({ ...event, version: 2 }, context);

    expect(deadLetter.publish).toHaveBeenCalledWith(context, 'Unsupported version 2 of PingRequested (supported: 1)');
    expect(pongs.handlePingRequested).not.toHaveBeenCalled();
  });
});
