import { type FormEvent, useState } from 'react';
import { createPing, type CreatePingResult, type Ping } from './pings.api';

interface LastSent {
  message: string;
  key: string;
  result: CreatePingResult;
}

interface Props {
  onCreated: (ping: Ping) => void;
}

/**
 * One Idempotency-Key per user intent:
 * - created on the first send of a text;
 * - reused if the send fails (network, 5xx), so retrying never creates two pings;
 * - dropped when the send succeeds or the text changes (new intent, new key).
 */
export function PingForm({ onCreated }: Props) {
  const [message, setMessage] = useState('');
  const [pendingKey, setPendingKey] = useState<string | null>(null);
  const [lastSent, setLastSent] = useState<LastSent | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [sending, setSending] = useState(false);

  async function send(text: string, key: string): Promise<void> {
    setSending(true);
    setError(null);
    try {
      const result = await createPing(text, key);
      setLastSent({ message: text, key, result });
      setPendingKey(null);
      onCreated(result.ping);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setSending(false);
    }
  }

  function handleSubmit(event: FormEvent<HTMLFormElement>): void {
    event.preventDefault();
    const key = pendingKey ?? crypto.randomUUID();
    setPendingKey(key);
    void send(message, key);
  }

  function handleChange(text: string): void {
    setMessage(text);
    setPendingKey(null);
  }

  return (
    <section className="card">
      <h2>New ping</h2>
      <form onSubmit={handleSubmit}>
        <label htmlFor="message">Message</label>
        <textarea
          id="message"
          value={message}
          maxLength={500}
          onChange={(event) => handleChange(event.target.value)}
        />
        <button type="submit" disabled={sending || message.trim() === ''}>
          {pendingKey && error ? 'Retry (same key)' : 'Send ping'}
        </button>
      </form>

      {error && (
        <p role="alert" className="error">
          {error}
        </p>
      )}

      {lastSent && (
        <div aria-label="last send">
          <p>
            Ping <code>{lastSent.result.ping.id}</code> with status <strong>{lastSent.result.ping.status}</strong>
          </p>
          <p>
            Idempotency-Key: <code>{lastSent.key}</code>
          </p>
          {lastSent.result.replayed && (
            <p className="replayed">Replayed response (Idempotent-Replayed: true): no new ping was created.</p>
          )}
          <button type="button" disabled={sending} onClick={() => void send(lastSent.message, lastSent.key)}>
            Resend with the same key
          </button>
        </div>
      )}
    </section>
  );
}