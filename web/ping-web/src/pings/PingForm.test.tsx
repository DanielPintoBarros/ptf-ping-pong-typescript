import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { PingForm } from './PingForm';
import { createPing, type Ping } from './pings.api';

vi.mock('./pings.api', async (importOriginal) => ({
  ...(await importOriginal<typeof import('./pings.api')>()),
  createPing: vi.fn(),
}));

const createPingMock = vi.mocked(createPing);

const ping: Ping = {
  id: '6f1c1a52-8d0e-4c43-9a3e-0d8b2b0f7d11',
  message: 'hello',
  status: 'REQUESTED',
  validatedBy: null,
  validatedAt: null,
  createdAt: '2026-12-01T12:00:00.000Z',
};

const keyOfCall = (index: number) => createPingMock.mock.calls[index][1];

describe('PingForm', () => {
  beforeEach(() => {
    createPingMock.mockReset();
  });

  it('sends with a new Idempotency-Key and notifies the parent', async () => {
    createPingMock.mockResolvedValue({ ping, replayed: false });
    const onCreated = vi.fn();
    render(<PingForm onCreated={onCreated} />);

    await userEvent.type(screen.getByLabelText('Message'), 'hello');
    await userEvent.click(screen.getByRole('button', { name: 'Send ping' }));

    expect(createPingMock).toHaveBeenCalledWith('hello', expect.stringMatching(/^[0-9a-f-]{36}$/));
    expect(onCreated).toHaveBeenCalledWith(ping);
    expect(await screen.findByText(ping.id)).toBeInTheDocument();
  });

  it('"Resend with the same key" reuses the key and shows the replay', async () => {
    createPingMock.mockResolvedValueOnce({ ping, replayed: false }).mockResolvedValueOnce({ ping, replayed: true });
    render(<PingForm onCreated={vi.fn()} />);

    await userEvent.type(screen.getByLabelText('Message'), 'hello');
    await userEvent.click(screen.getByRole('button', { name: 'Send ping' }));
    await userEvent.click(await screen.findByRole('button', { name: 'Resend with the same key' }));

    expect(keyOfCall(1)).toBe(keyOfCall(0));
    expect(await screen.findByText(/Idempotent-Replayed: true/)).toBeInTheDocument();
  });

  it('after a failure, retrying reuses the key', async () => {
    createPingMock.mockRejectedValueOnce(new TypeError('Failed to fetch')).mockResolvedValueOnce({ ping, replayed: false });
    render(<PingForm onCreated={vi.fn()} />);

    await userEvent.type(screen.getByLabelText('Message'), 'hello');
    await userEvent.click(screen.getByRole('button', { name: 'Send ping' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Failed to fetch');

    await userEvent.click(screen.getByRole('button', { name: 'Retry (same key)' }));

    expect(createPingMock).toHaveBeenCalledTimes(2);
    expect(keyOfCall(1)).toBe(keyOfCall(0));
  });

  it('changing the text after a failure generates a new key', async () => {
    createPingMock.mockRejectedValueOnce(new TypeError('Failed to fetch')).mockResolvedValueOnce({ ping, replayed: false });
    render(<PingForm onCreated={vi.fn()} />);

    await userEvent.type(screen.getByLabelText('Message'), 'hello');
    await userEvent.click(screen.getByRole('button', { name: 'Send ping' }));
    await screen.findByRole('alert');

    await userEvent.type(screen.getByLabelText('Message'), '!');
    await userEvent.click(screen.getByRole('button', { name: 'Send ping' }));

    expect(createPingMock).toHaveBeenLastCalledWith('hello!', expect.any(String));
    expect(keyOfCall(1)).not.toBe(keyOfCall(0));
  });

  it('does not allow sending an empty message', () => {
    render(<PingForm onCreated={vi.fn()} />);
    expect(screen.getByRole('button', { name: 'Send ping' })).toBeDisabled();
  });
});