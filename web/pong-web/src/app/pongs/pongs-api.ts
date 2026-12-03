import { HttpClient, HttpParams } from '@angular/common/http';
import { inject, Injectable } from '@angular/core';
import { map, type Observable } from 'rxjs';
import type { Pong, PongStatus, ValidatePongResult } from './pong';

/** Same prefix as proxy.conf.json: /api/pongs → http://localhost:3001/pongs. */
const BASE_URL = '/api/pongs';

@Injectable({ providedIn: 'root' })
export class PongsApi {
  private readonly http = inject(HttpClient);

  list(status?: PongStatus): Observable<Pong[]> {
    const params = status ? new HttpParams().set('status', status) : undefined;
    return this.http.get<Pong[]>(BASE_URL, { params });
  }

  // POST /pongs/:id/validate. The action is idempotent on the server (conditional UPDATE),
  validate(id: string, validatedBy: string): Observable<ValidatePongResult> {
    return this.http
      .post<Pong>(`${BASE_URL}/${encodeURIComponent(id)}/validate`, { validatedBy }, { observe: 'response' })
      .pipe(
        map((res) => ({
          pong: res.body as Pong,
          replayed: res.headers.get('Idempotent-Replayed') === 'true',
        })),
      );
  }
}