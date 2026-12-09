import {
  backoffDelayMs,
  classifyPublishError,
  DEFAULT_PUBLISH_FAILURE_POLICY,
  describePublishError,
} from './publish-failure.js';

const kafkaError = (name: string, extra: Record<string, unknown> = {}): Error =>
  Object.assign(new Error(`${name} happened`), { name, ...extra });

const protocolError = (type: string, retriable: boolean) => kafkaError('KafkaJSProtocolError', { type, retriable });

/** kafkajs gives up after its internal retries with this wrapper; the real error is in `cause`. */
const retriesExceeded = (cause: Error) => kafkaError('KafkaJSNumberOfRetriesExceeded', { retriable: false, cause });

describe('classifyPublishError', () => {
  it.each([
    ['broker unreachable', kafkaError('KafkaJSConnectionError')],
    ['connection closed', kafkaError('KafkaJSConnectionClosedError')],
    ['request timeout', kafkaError('KafkaJSRequestTimeoutError')],
    ['leader election (retriable protocol error)', protocolError('NOT_LEADER_FOR_PARTITION', true)],
    ['retries exhausted on a connection error', retriesExceeded(kafkaError('KafkaJSConnectionError'))],
  ])('transient: %s', (_, error) => {
    expect(classifyPublishError(error)).toBe('transient');
  });

  it.each([
    ['message too large', protocolError('MESSAGE_TOO_LARGE', false)],
    ['no permission on the topic', protocolError('TOPIC_AUTHORIZATION_FAILED', false)],
    ['invalid record', protocolError('INVALID_RECORD', false)],
    ['wrapped by the retry helper', retriesExceeded(protocolError('MESSAGE_TOO_LARGE', false))],
  ])('permanent: %s', (_, error) => {
    expect(classifyPublishError(error)).toBe('permanent');
  });

  it.each([
    ['topic that does not exist (retriable in kafkajs)', retriesExceeded(protocolError('UNKNOWN_TOPIC_OR_PARTITION', true))],
    ['plain error', new Error('boom')],
    ['not even an Error', 'boom'],
  ])('unknown: %s', (_, error) => {
    expect(classifyPublishError(error)).toBe('unknown');
  });
});

describe('backoffDelayMs', () => {
  const noJitter = () => 0.5; // random() * 2 - 1 = 0

  it('doubles from 1 s and stops at 5 min', () => {
    expect([1, 2, 3, 4, 9, 10, 20, 500].map((n) => backoffDelayMs(n, DEFAULT_PUBLISH_FAILURE_POLICY, noJitter))).toEqual([
      1_000, 2_000, 4_000, 8_000, 256_000, 300_000, 300_000, 300_000,
    ]);
  });

  it('applies up to +/- 20 % jitter', () => {
    expect(backoffDelayMs(1, DEFAULT_PUBLISH_FAILURE_POLICY, () => 0)).toBe(800);
    expect(backoffDelayMs(1, DEFAULT_PUBLISH_FAILURE_POLICY, () => 1)).toBe(1_200);
  });

  it('20 attempts of an unclassified error take about an hour before parking', () => {
    const total = Array.from({ length: 19 }, (_, i) => backoffDelayMs(i + 1, DEFAULT_PUBLISH_FAILURE_POLICY, noJitter))
      .reduce((a, b) => a + b, 0);
    expect(total / 60_000).toBeGreaterThan(55);
    expect(total / 60_000).toBeLessThan(65);
  });
});

describe('describePublishError', () => {
  it('includes the causes, outermost first', () => {
    const text = describePublishError(retriesExceeded(protocolError('MESSAGE_TOO_LARGE', false)));
    expect(text).toBe(
      'KafkaJSNumberOfRetriesExceeded: KafkaJSNumberOfRetriesExceeded happened <- ' +
        'KafkaJSProtocolError [MESSAGE_TOO_LARGE]: KafkaJSProtocolError happened',
    );
  });
});
