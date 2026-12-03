import { QueryFailedError } from 'typeorm';

/** 23505 = unique_violation in PostgreSQL. */
export function isUniqueViolation(error: unknown): boolean {
  return (
    error instanceof QueryFailedError &&
    (error as QueryFailedError & { driverError?: { code?: string } }).driverError?.code === '23505'
  );
}