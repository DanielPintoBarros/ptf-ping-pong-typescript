import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { PingList } from './PingList';
import type { Ping } from './pings.api';

const requested: Ping = {
  id: '6f1c1a52-8d0e-4c43-9a3e-0d8b2b0f7d11',
  message: 'hello',
  status: 'REQUESTED',
  validatedBy: null,
  validatedAt: null,
  createdAt: '2026-12-01T12:00:00.000Z',
};
const validated: Ping = {
  ...requested,
  id: '0b6a3f0e-2c1d-4f5e-9a8b-7c6d5e4f3a2b',
  message: 'bye',
  status: 'VALIDATED',
  validatedBy: 'daniel',
  validatedAt: '2026-12-01T12:01:00.000Z',
};

const noop = () => {};

describe('PingList', () => {
  it('shows "Loading…" before the first response', () => {
    render(<PingList pings={null} error={null} status={undefined} onStatusChange={noop} />);
    expect(screen.getByText('Loading…')).toBeInTheDocument();
  });

  it('shows a notice when the list is empty', () => {
    render(<PingList pings={[]} error={null} status={undefined} onStatusChange={noop} />);
    expect(screen.getByText('No pings found.')).toBeInTheDocument();
  });

  it('shows one row per ping with status and who validated it', () => {
    render(<PingList pings={[validated, requested]} error={null} status={undefined} onStatusChange={noop} />);

    const validatedRow = screen.getByTestId(`ping-${validated.id}`);
    expect(within(validatedRow).getByText('bye')).toBeInTheDocument();
    expect(within(validatedRow).getByText('VALIDATED')).toBeInTheDocument();
    expect(within(validatedRow).getByText('daniel')).toBeInTheDocument();

    const requestedRow = screen.getByTestId(`ping-${requested.id}`);
    expect(within(requestedRow).getByText('REQUESTED')).toBeInTheDocument();
  });

  it('keeps the last list on screen when a refresh fails', () => {
    render(<PingList pings={[requested]} error="Failed to fetch" status={undefined} onStatusChange={noop} />);

    expect(screen.getByRole('alert')).toHaveTextContent('Failed to fetch');
    expect(screen.getByTestId(`ping-${requested.id}`)).toBeInTheDocument();
  });

  it('filter buttons notify the parent and mark the active filter', async () => {
    const onStatusChange = vi.fn();
    render(<PingList pings={[]} error={null} status="VALIDATED" onStatusChange={onStatusChange} />);

    expect(screen.getByRole('button', { name: 'Validated' })).toHaveAttribute('aria-pressed', 'true');
    expect(screen.getByRole('button', { name: 'All' })).toHaveAttribute('aria-pressed', 'false');

    await userEvent.click(screen.getByRole('button', { name: 'Awaiting pong' }));
    expect(onStatusChange).toHaveBeenCalledWith('REQUESTED');

    await userEvent.click(screen.getByRole('button', { name: 'All' }));
    expect(onStatusChange).toHaveBeenLastCalledWith(undefined);
  });
});