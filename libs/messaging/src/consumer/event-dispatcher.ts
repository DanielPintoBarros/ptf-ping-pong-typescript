import { Injectable, Logger } from '@nestjs/common';
import type { KafkaContext } from '@nestjs/microservices';
import { z } from 'zod';
import { DeadLetterPublisher } from '../dead-letter/dead-letter.publisher.js';

/** Schema and handler for ONE version of ONE event type. */
export interface EventHandler {
  readonly schema: z.ZodType;
  handle(event: unknown): Promise<void>;
}

/**
 * Handlers per event type and version:
 * `{ PongValidated: { 1: on(pongValidatedV1Schema, ...), 2: on(pongValidatedV2Schema, ...) } }`.
 */
export type EventHandlers = Readonly<Record<string, Readonly<Record<number, EventHandler>>>>;

/** Binds a schema to its handler, typing the event the handler receives from the schema. */
export function on<TSchema extends z.ZodType>(
  schema: TSchema,
  handle: (event: z.output<TSchema>) => Promise<void>,
): EventHandler {
  return { schema, handle: (event) => handle(event as z.output<TSchema>) };
}

export type DispatchOutcome = 'handled' | 'ignored' | 'dead-lettered';

/**
 * Routes a consumed message by (type, version), validates it and runs the matching handler.
 * - no "type" field                       → DLQ (permanent error)
 * - type this consumer does not handle    → ignored (the topic carries every event of its producer)
 * - known type, version not supported     → DLQ, so the event is kept until the consumer learns that version
 * - schema validation fails               → DLQ
 * - handler throws                        → rethrown: the offset is not committed and Kafka redelivers
 */
@Injectable()
export class EventDispatcher {
  private readonly logger = new Logger(EventDispatcher.name);

  constructor(private readonly deadLetter: DeadLetterPublisher) {}

  async dispatch(value: unknown, context: KafkaContext, handlers: EventHandlers): Promise<DispatchOutcome> {
    const { type, version } = typeof value === 'object' && value !== null ? (value as Record<string, unknown>) : {};

    if (typeof type !== 'string') {
      await this.deadLetter.publish(context, 'Message has no "type" field');
      return 'dead-lettered';
    }

    // Object.hasOwn: a type such as "constructor" must not resolve to a prototype property.
    if (!Object.hasOwn(handlers, type)) {
      this.logger.debug(`Ignoring event ${type}`);
      return 'ignored';
    }

    const versions = handlers[type];
    if (typeof version !== 'number' || !Object.hasOwn(versions, version)) {
      const supported = Object.keys(versions).join(', ');
      await this.deadLetter.publish(
        context,
        `Unsupported version ${JSON.stringify(version)} of ${type} (supported: ${supported})`,
      );
      return 'dead-lettered';
    }

    const handler = versions[version];
    const parsed = handler.schema.safeParse(value);
    if (!parsed.success) {
      await this.deadLetter.publish(context, z.prettifyError(parsed.error));
      return 'dead-lettered';
    }

    await handler.handle(parsed.data);
    return 'handled';
  }
}
