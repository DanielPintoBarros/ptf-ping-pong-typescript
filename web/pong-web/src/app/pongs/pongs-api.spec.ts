import { provideHttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { firstValueFrom } from 'rxjs';
import type { Pong } from './pong';
import { PongsApi } from './pongs-api';

const pong: Pong = {
  id: '0b6e3f0a-2f8e-4a4f-9a51-6a3e1c9b7d22',
  pingId: '6f1c1a52-8d0e-4c43-9a3e-0d8b2b0f7d11',
  message: 'hello',
  status: 'PENDING_VALIDATION',
  validatedBy: null,
  validatedAt: null,
  createdAt: '2026-12-01T12:00:00.000Z',
};

describe('PongsApi', () => {
  let api: PongsApi;
  let http: HttpTestingController;

  beforeEach(() => {
    TestBed.configureTestingModule({ providers: [provideHttpClient(), provideHttpClientTesting()] });
    api = TestBed.inject(PongsApi);
    http = TestBed.inject(HttpTestingController);
  });

  afterEach(() => http.verify());

  it('list without a filter calls GET /api/pongs', async () => {
    const result = firstValueFrom(api.list());
    const req = http.expectOne('/api/pongs');
    expect(req.request.method).toBe('GET');
    req.flush([pong]);
    expect(await result).toEqual([pong]);
  });

  it('list with a status sends the query param', () => {
    api.list('PENDING_VALIDATION').subscribe();
    http.expectOne('/api/pongs?status=PENDING_VALIDATION').flush([]);
  });

  it('validate sends validatedBy and reads the Idempotent-Replayed header', async () => {
    const validated = { ...pong, status: 'VALIDATED', validatedBy: 'daniel' };

    const first = firstValueFrom(api.validate(pong.id, 'daniel'));
    const req1 = http.expectOne(`/api/pongs/${pong.id}/validate`);
    expect(req1.request.method).toBe('POST');
    expect(req1.request.body).toEqual({ validatedBy: 'daniel' });
    req1.flush(validated);
    expect(await first).toEqual({ pong: validated, replayed: false });

    const second = firstValueFrom(api.validate(pong.id, 'daniel'));
    http.expectOne(`/api/pongs/${pong.id}/validate`).flush(validated, { headers: { 'Idempotent-Replayed': 'true' } });
    expect((await second).replayed).toBe(true);
  });
});