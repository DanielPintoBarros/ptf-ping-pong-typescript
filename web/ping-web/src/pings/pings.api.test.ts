import { afterEach, describe, expect, it, vi } from 'vitest';
import { ApiError, createPing, listPings } from './pings.api';

const ping = {
  id: '6f1c1a52-8d0e-4c43-9a3e-0d8b2b0f7d11',
  message: 'hello',
  status: 'REQUESTED',
  validatedBy: null,
  validatedAt: null,
  createdAt: '2026-12-01T12:00:00.000Z',
};

function mockFetch(response: Response) {
  const fetchMock = vi.fn().mockResolvedValue(response);
  vi.stubGlobal('fetch', fetchMock);
  return fetchMock;
}

afterEach(() => vi.unstubAllGlobals());

describe('pings.api', () => {
  it('createPing sends the message and the Idempotency-Key header', async () => {
    const fetchMock = mockFetch(new Response(JSON.stringify(ping), { status: 202 }));

    const result = await createPing('hello', 'key-123456');

    expect(fetchMock).toHaveBeenCalledWith('/api/pings', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Idempotency-Key': 'key-123456' },
      body: JSON.stringify({ message: 'hello' }),
    });
    expect(result).toEqual({ ping, replayed: false });
  });

  it('createPing sets replayed when the server returns Idempotent-Replayed', async () => {
    mockFetch(new Response(JSON.stringify(ping), { status: 202, headers: { 'Idempotent-Replayed': 'true' } }));

    const result = await createPing('hello', 'key-123456');

    expect(result.replayed).toBe(true);
  });

  it('createPing turns the Nest error body into an ApiError', async () => {
    mockFetch(
      new Response(JSON.stringify({ statusCode: 422, message: 'Idempotency-Key already used with a different payload' }), {
        status: 422,
      }),
    );

    const error = await createPing('another', 'key-123456').catch((err: unknown) => err);

    expect(error).toBeInstanceOf(ApiError);
    expect(error).toMatchObject({ status: 422, message: 'Idempotency-Key already used with a different payload' });
  });

  it('listPings without a filter calls GET /api/pings', async () => {
    const fetchMock = mockFetch(new Response(JSON.stringify([ping]), { status: 200 }));

    await expect(listPings()).resolves.toEqual([ping]);
    expect(fetchMock).toHaveBeenCalledWith('/api/pings', { signal: undefined });
  });

  it('listPings with a status sends the filter in the query and passes the signal on', async () => {
    const fetchMock = mockFetch(new Response('[]', { status: 200 }));
    const controller = new AbortController();

    await listPings('VALIDATED', controller.signal);

    expect(fetchMock).toHaveBeenCalledWith('/api/pings?status=VALIDATED', { signal: controller.signal });
  });

  it('ApiError uses the HTTP status when the body is not JSON', async () => {
    mockFetch(new Response('Bad Gateway', { status: 502 }));

    await expect(listPings()).rejects.toMatchObject({ status: 502, message: 'HTTP 502' });
  });
});