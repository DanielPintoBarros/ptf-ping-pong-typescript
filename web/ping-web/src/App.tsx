import { useState } from 'react';
import { PingForm } from './pings/PingForm';
import { PingList } from './pings/PingList';
import type { PingStatus } from './pings/pings.api';
import { usePings } from './pings/use-pings';

const POLL_INTERVAL_MS = 2000;

export function App() {
  const [status, setStatus] = useState<PingStatus | undefined>(undefined);
  const { pings, error, refresh } = usePings(status, POLL_INTERVAL_MS);

  return (
    <main>
      <h1>Ping</h1>
      <p className="hint">
        Send a ping, validate the pong in the pong front end (http://localhost:4200) and watch the status change here.
      </p>
      <PingForm onCreated={refresh} />
      <PingList pings={pings} error={error} status={status} onStatusChange={setStatus} />
    </main>
  );
}