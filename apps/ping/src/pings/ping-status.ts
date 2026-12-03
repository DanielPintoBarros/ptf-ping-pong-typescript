export const PingStatus = {
  Requested: 'REQUESTED',
  Validated: 'VALIDATED',
} as const;

export type PingStatus = (typeof PingStatus)[keyof typeof PingStatus];