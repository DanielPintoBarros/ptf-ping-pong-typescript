/**
 * How the relay reacts when sending an outbox row to Kafka fails (ADR-0012).
 *
 * - transient: the broker is the problem (down, timeout, leader election). Backoff, no attempt limit.
 * - permanent: the message itself can never be published. Park it right away.
 * - unknown: backoff like a transient error, but park it once `maxAttempts` is reached.
 */
export type PublishFailureKind = 'transient' | 'permanent' | 'unknown';

export interface PublishFailurePolicy {
  /** Delay before the 2nd attempt; doubles on every failure. */
  baseDelayMs: number;
  /** Ceiling for the delay. */
  maxDelayMs: number;
  /** Random +/- share of the delay, so replicas and services don't retry in lockstep. */
  jitterRatio: number;
  /** Attempts after which an unclassified error parks the row (about 1 h with the defaults). */
  maxAttempts: number;
}

export const DEFAULT_PUBLISH_FAILURE_POLICY: PublishFailurePolicy = {
  baseDelayMs: 1_000,
  maxDelayMs: 5 * 60_000,
  jitterRatio: 0.2,
  maxAttempts: 20,
};

/** Broker answers that no retry will change for this message. */
const PERMANENT_PROTOCOL_ERRORS = new Set([
  'MESSAGE_TOO_LARGE',
  'RECORD_LIST_TOO_LARGE',
  'INVALID_RECORD',
  'INVALID_TOPIC_EXCEPTION',
  'TOPIC_AUTHORIZATION_FAILED',
  'CLUSTER_AUTHORIZATION_FAILED',
]);

/** Errors about reaching the broker, not about the message. */
const TRANSIENT_ERRORS = new Set([
  'KafkaJSConnectionError',
  'KafkaJSConnectionClosedError',
  'KafkaJSRequestTimeoutError',
  'KafkaJSBrokerNotFound',
]);

/**
 * Protocol errors that kafkajs marks as retriable but that, when they persist, usually mean
 * a configuration problem (e.g. a topic that was never created): they count towards the limit.
 */
const RETRIABLE_BUT_SUSPICIOUS = new Set(['UNKNOWN_TOPIC_OR_PARTITION']);

interface ErrorLike {
  name?: unknown;
  type?: unknown;
  retriable?: unknown;
  message?: unknown;
  cause?: unknown;
}

/** The error and its causes, outermost first (kafkajs wraps the real error in `cause`). */
function causeChain(error: unknown): ErrorLike[] {
  const chain: ErrorLike[] = [];
  let current = error;
  while (current && typeof current === 'object' && chain.length < 10) {
    chain.push(current as ErrorLike);
    current = (current as ErrorLike).cause;
  }
  return chain;
}

export function classifyPublishError(error: unknown): PublishFailureKind {
  const chain = causeChain(error);

  if (chain.some((e) => typeof e.type === 'string' && PERMANENT_PROTOCOL_ERRORS.has(e.type))) return 'permanent';
  if (chain.some((e) => typeof e.type === 'string' && RETRIABLE_BUT_SUSPICIOUS.has(e.type))) return 'unknown';

  const transient = chain.some(
    (e) =>
      (typeof e.name === 'string' && TRANSIENT_ERRORS.has(e.name)) ||
      (e.name === 'KafkaJSProtocolError' && e.retriable === true),
  );
  return transient ? 'transient' : 'unknown';
}

/** Delay before the next attempt, given how many attempts have already failed (>= 1). */
export function backoffDelayMs(
  failedAttempts: number,
  policy: PublishFailurePolicy = DEFAULT_PUBLISH_FAILURE_POLICY,
  random: () => number = Math.random,
): number {
  const exponential = Math.min(policy.baseDelayMs * 2 ** Math.max(failedAttempts - 1, 0), policy.maxDelayMs);
  const jitter = exponential * policy.jitterRatio * (random() * 2 - 1);
  return Math.max(0, Math.round(exponential + jitter));
}

/** "Name [protocol type]: message <- cause ...", outermost first, trimmed to fit the last_error column comfortably. */
export function describePublishError(error: unknown): string {
  const text = causeChain(error)
    .map((e) => {
      const name = typeof e.name === 'string' ? e.name : 'Error';
      const type = typeof e.type === 'string' ? ` [${e.type}]` : '';
      return `${name}${type}: ${typeof e.message === 'string' ? e.message : '(no message)'}`;
    })
    .join(' <- ');
  return (text || String(error)).slice(0, 2000);
}
