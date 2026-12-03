import { HttpErrorResponse } from '@angular/common/http';
import { Component, inject, InjectionToken, signal } from '@angular/core';
import { takeUntilDestroyed, toObservable } from '@angular/core/rxjs-interop';
import { catchError, EMPTY, finalize, interval, merge, startWith, Subject, switchMap, exhaustMap } from 'rxjs';
import type { Pong, PongStatus } from './pong';
import { PongsApi } from './pongs-api';

/** Polling interval for the list. A token so tests can use a small value. */
export const POLL_INTERVAL_MS = new InjectionToken<number>('POLL_INTERVAL_MS', { factory: () => 3000 });

type Filter = PongStatus | 'ALL';

interface Feedback {
  kind: 'ok' | 'replayed' | 'error';
  text: string;
}

const NAME_STORAGE_KEY = 'pong-web:validated-by';

/**
 * The "validating user" screen: lists the pongs (created by the Kafka consumer) and
 * calls POST /pongs/:id/validate. The front end doesn't know about Kafka; it only sees the pong database.
 */
@Component({
  selector: 'app-pong-board',
  templateUrl: './pong-board.html',
  styleUrl: './pong-board.css',
})
export class PongBoard {
  private readonly api = inject(PongsApi);
  private readonly pollIntervalMs = inject(POLL_INTERVAL_MS);
  private readonly refresh$ = new Subject<void>();

  protected readonly filter = signal<Filter>('PENDING_VALIDATION');
  protected readonly validatedBy = signal(loadName());
  protected readonly pongs = signal<Pong[]>([]);
  protected readonly loadError = signal<string | null>(null);
  protected readonly busyId = signal<string | null>(null);
  protected readonly feedback = signal<Feedback | null>(null);

  constructor() {
    // Changing the filter restarts polling (switchMap cancels the previous one); refresh$ forces an immediate read.
    toObservable(this.filter)
      .pipe(
        switchMap((filter) =>
          merge(
            interval(this.pollIntervalMs).pipe(
                exhaustMap(() => this.api.list())
            ),
            this.refresh$
          ).pipe(
            startWith(undefined), // first read right away, without waiting for the interval
            switchMap(() =>
              this.api.list(filter === 'ALL' ? undefined : filter).pipe(
                catchError((err: unknown) => {
                  this.loadError.set(describeError(err));
                  return EMPTY;
                }),
              ),
            ),
          ),
        ),
        takeUntilDestroyed(),
      )
      .subscribe((pongs) => {
        this.pongs.set(pongs);
        this.loadError.set(null);
      });
  }

  protected setFilter(value: string): void {
    this.filter.set(value as Filter);
  }

  protected validate(pong: Pong): void {
    const name = this.validatedBy().trim();
    if (!name) return;
    saveName(name);

    this.busyId.set(pong.id);
    this.api
      .validate(pong.id, name)
      .pipe(finalize(() => this.busyId.set(null)))
      .subscribe({
        next: ({ replayed }) => {
          const id = pong.id.slice(0, 8);
          this.feedback.set(
            replayed
              ? { kind: 'replayed', text: `Pong ${id} was already validated (Idempotent-Replayed): no new event.` }
              : { kind: 'ok', text: `Pong ${id} validated. PongValidated goes to pong.events on the next outbox cycle.` },
          );
          this.refresh$.next();
        },
        error: (err: unknown) => this.feedback.set({ kind: 'error', text: describeError(err) }),
      });
  }
}

function describeError(err: unknown): string {
  if (err instanceof HttpErrorResponse) {
    if (err.status === 0) return 'No connection to the pong service (is it running on port 3001?)';
    const message = (err.error as { message?: unknown } | null)?.message;
    if (Array.isArray(message)) return message.join('; ');
    if (message) return String(message);
    return `HTTP ${err.status}`;
  }
  return err instanceof Error ? err.message : String(err);
}

function loadName(): string {
  try {
    return localStorage.getItem(NAME_STORAGE_KEY) ?? '';
  } catch {
    return '';
  }
}

function saveName(name: string): void {
  try {
    localStorage.setItem(NAME_STORAGE_KEY, name);
  } catch {
    // private window: the name just isn't remembered
  }
}