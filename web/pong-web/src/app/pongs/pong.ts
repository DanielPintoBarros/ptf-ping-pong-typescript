/** Mirrors what the pong service returns. Dates arrive as ISO strings in the JSON. */
export type PongStatus = 'PENDING_VALIDATION' | 'VALIDATED';

export interface Pong {
  id: string;
  pingId: string;
  message: string;
  status: PongStatus;
  validatedBy: string | null;
  validatedAt: string | null;
  createdAt: string;
}

export interface ValidatePongResult {
  pong: Pong;
  /** true when the pong was already validated: the server did not emit a second event. */
  replayed: boolean;
}