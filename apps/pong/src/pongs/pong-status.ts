export const PongStatus = {
  PendingValidation: 'PENDING_VALIDATION',
  Validated: 'VALIDATED',
} as const;

export type PongStatus = (typeof PongStatus)[keyof typeof PongStatus];