import { z } from 'zod';
import { EventDispatcher, type EventHandlers, on } from './event-dispatcher.js';

describe('EventDispatcher', () => {
  const deadLetter = { publish: vi.fn() };
  const context = {} as never;
  const v1 = vi.fn();
  const v2 = vi.fn();

  const v1Schema = z.object({ type: z.literal('ThingHappened'), version: z.literal(1), name: z.string() });
  const v2Schema = z.object({
    type: z.literal('ThingHappened'),
    version: z.literal(2),
    name: z.object({ first: z.string() }),
  });

  const handlers: EventHandlers = {
    ThingHappened: {
      1: on(v1Schema, v1),
      2: on(v2Schema, v2),
    },
  };

  let dispatcher: EventDispatcher;

  beforeEach(() => {
    vi.resetAllMocks();
    dispatcher = new EventDispatcher(deadLetter as never);
  });

  it('runs the handler of the version in the message', async () => {
    const v1Event = { type: 'ThingHappened', version: 1, name: 'a' };
    const v2Event = { type: 'ThingHappened', version: 2, name: { first: 'b' } };

    await expect(dispatcher.dispatch(v1Event, context, handlers)).resolves.toBe('handled');
    await expect(dispatcher.dispatch(v2Event, context, handlers)).resolves.toBe('handled');

    expect(v1).toHaveBeenCalledExactlyOnceWith(v1Event);
    expect(v2).toHaveBeenCalledExactlyOnceWith(v2Event);
    expect(deadLetter.publish).not.toHaveBeenCalled();
  });

  it('passes the parsed value, without fields outside the schema', async () => {
    await dispatcher.dispatch({ type: 'ThingHappened', version: 1, name: 'a', extra: true }, context, handlers);

    expect(v1).toHaveBeenCalledWith({ type: 'ThingHappened', version: 1, name: 'a' });
  });

  it('ignores types it does not handle', async () => {
    await expect(dispatcher.dispatch({ type: 'OtherThing', version: 1 }, context, handlers)).resolves.toBe('ignored');

    expect(deadLetter.publish).not.toHaveBeenCalled();
  });

  it('ignores a type that matches an Object prototype property', async () => {
    await expect(dispatcher.dispatch({ type: 'constructor', version: 1 }, context, handlers)).resolves.toBe(
      'ignored',
    );
  });

  it.each([
    ['not an object', 'garbage'],
    ['null', null],
    ['no type', { version: 1 }],
    ['type that is not a string', { type: 42, version: 1 }],
  ])('sends a message with %s to the DLQ', async (_, value) => {
    await expect(dispatcher.dispatch(value, context, handlers)).resolves.toBe('dead-lettered');

    expect(deadLetter.publish).toHaveBeenCalledWith(context, 'Message has no "type" field');
  });

  it.each([
    ['an unknown version', 3, 'Unsupported version 3 of ThingHappened (supported: 1, 2)'],
    ['no version', undefined, 'Unsupported version undefined of ThingHappened (supported: 1, 2)'],
    ['a version that is not a number', '1', 'Unsupported version "1" of ThingHappened (supported: 1, 2)'],
  ])('sends a known type with %s to the DLQ', async (_, version, reason) => {
    await expect(dispatcher.dispatch({ type: 'ThingHappened', version }, context, handlers)).resolves.toBe(
      'dead-lettered',
    );

    expect(deadLetter.publish).toHaveBeenCalledWith(context, reason);
    expect(v1).not.toHaveBeenCalled();
    expect(v2).not.toHaveBeenCalled();
  });

  it('validates with the schema of the version in the message', async () => {
    // a valid v1 body labelled as v2
    await expect(
      dispatcher.dispatch({ type: 'ThingHappened', version: 2, name: 'a' }, context, handlers),
    ).resolves.toBe('dead-lettered');

    expect(deadLetter.publish).toHaveBeenCalledWith(context, expect.stringContaining('name'));
    expect(v1).not.toHaveBeenCalled();
    expect(v2).not.toHaveBeenCalled();
  });

  it('rethrows handler errors so Kafka redelivers', async () => {
    v1.mockRejectedValueOnce(new Error('database down'));

    await expect(
      dispatcher.dispatch({ type: 'ThingHappened', version: 1, name: 'a' }, context, handlers),
    ).rejects.toThrow('database down');
    expect(deadLetter.publish).not.toHaveBeenCalled();
  });
});
