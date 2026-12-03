import { act, renderHook, waitFor } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { listPings, type Ping, type PingStatus } from './pings.api';
import { usePings } from './use-pings';

vi.mock('./pings.api', async (importOriginal) => ({
  ...(await importOriginal<typeof import('./pings.api')>()),
  listPings: vi.fn(),
}));

const listPingsMock = vi.mocked(listPings);

const requested: Ping = {
  id: '6f1c1a52-8d0e-4c43-9a3e-0d8b2b0f7d11',
  message: 'hello',
  status: 'REQUESTED',
  validatedBy: null,
  validatedAt: null,
  createdAt: '2026-12-01T12:00:00.000Z',
};
const validated: Ping = { ...requested, status: 'VALIDATED', validatedBy: 'daniel', validatedAt: '2026-12-01T12:01:00.000Z' };

// The interval must be longer than waitFor's check cycle (50 ms), otherwise the
// intermediate state (e.g. the error) has already changed before the test looks.
const POLL_MS = 200;

describe('usePings', () => {
  beforeEach(() => {
    listPingsMock.mockReset();
  });

  it('polls again every interval and reflects the status change', async () => {
    listPingsMock.mockResolvedValueOnce([requested]).mockResolvedValue([validated]);

    const { result } = renderHook(() => usePings(undefined, POLL_MS));

    await waitFor(() => expect(result.current.pings).toEqual([requested]));
    await waitFor(() => expect(result.current.pings).toEqual([validated]));
  });

  it('a network error shows up, but polling continues and recovers', async () => {
    listPingsMock.mockRejectedValueOnce(new TypeError('Failed to fetch')).mockResolvedValue([requested]);

    const { result } = renderHook(() => usePings(undefined, POLL_MS));

    await waitFor(() => expect(result.current.error).toBe('Failed to fetch'));
    await waitFor(() => expect(result.current.pings).toEqual([requested]));
    expect(result.current.error).toBeNull();
  });

  it('changing the filter cancels the previous request and never shows the old filter list', async () => {
    listPingsMock.mockResolvedValue([requested]);
    const { result, rerender } = renderHook(({ status }) => usePings(status, 1000), {
      initialProps: { status: undefined as PingStatus | undefined },
    });
    await waitFor(() => expect(result.current.pings).toEqual([requested]));
    const firstSignal = listPingsMock.mock.calls[0][1];

    listPingsMock.mockResolvedValue([validated]);
    rerender({ status: 'VALIDATED' });

    expect(result.current.pings).toBeNull();
    expect(firstSignal?.aborted).toBe(true);
    expect(listPingsMock).toHaveBeenLastCalledWith('VALIDATED', expect.any(AbortSignal));
    await waitFor(() => expect(result.current.pings).toEqual([validated]));
  });

  it('refresh fetches immediately, without waiting for the interval', async () => {
    listPingsMock.mockResolvedValue([]);
    const { result } = renderHook(() => usePings(undefined, 60_000));
    await waitFor(() => expect(result.current.pings).toEqual([]));

    listPingsMock.mockResolvedValue([requested]);
    act(() => result.current.refresh());

    await waitFor(() => expect(result.current.pings).toEqual([requested]));
  });

  it('stops polling on unmount', async () => {
    listPingsMock.mockResolvedValue([]);
    const { result, unmount } = renderHook(() => usePings(undefined, 10));
    await waitFor(() => expect(result.current.pings).toEqual([]));

    unmount();
    const calls = listPingsMock.mock.calls.length;
    await new Promise((resolve) => setTimeout(resolve, 50));

    expect(listPingsMock).toHaveBeenCalledTimes(calls);
  });
});