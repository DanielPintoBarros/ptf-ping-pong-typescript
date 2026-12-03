export type PingStatus = 'REQUESTED' | 'VALIDATED';

export interface Ping {
  id: string;
  message: string;
  status: PingStatus;
  validatedBy: string | null;
  validatedAt: string | null;
  createdAt: string;
}

export interface CreatePingResult {
  ping: Ping;
  /** true when the server recognized the key and returned the existing ping. */
  replayed: boolean;
}

export class ApiError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
    this.name = 'ApiError';
  }
}

const BASE_URL = '/api/pings';

async function toApiError(res: Response): Promise<ApiError> {
  let message = `HTTP ${res.status}`;
  try {
    const body = (await res.json()) as { message?: unknown };
    if (Array.isArray(body.message)) message = body.message.join('; ');
    else if (body.message) message = String(body.message);
  } catch {
    // empty or non-JSON body (e.g. a 502 from the proxy while ping is down)
  }
  return new ApiError(res.status, message);
}

export async function createPing(message: string, idempotencyKey: string): Promise<CreatePingResult> {
  const res = await fetch(BASE_URL, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'Idempotency-Key': idempotencyKey },
    body: JSON.stringify({ message }),
  });
  if (!res.ok) throw await toApiError(res);
  return {
    ping: (await res.json()) as Ping,
    replayed: res.headers.get('Idempotent-Replayed') === 'true',
  };
}

// GET /pings
export async function listPings(status?: PingStatus, signal?: AbortSignal): Promise<Ping[]> {
  const url = status ? `${BASE_URL}?${new URLSearchParams({ status })}` : BASE_URL;
  const res = await fetch(url, { signal });
  if (!res.ok) throw await toApiError(res);
  return (await res.json()) as Ping[];
}