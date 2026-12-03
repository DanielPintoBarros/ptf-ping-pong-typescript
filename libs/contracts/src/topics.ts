export const Topics = {
  PingEvents: 'ping.events',
  PongEvents: 'pong.events',
} as const;

export type Topic = (typeof Topics)[keyof typeof Topics];

export const deadLetterTopic = (topic: string): string => `${topic}.dlq`;