import type { Ping, PingStatus } from './pings.api';

interface Props {
  pings: Ping[] | null;
  error: string | null;
  status: PingStatus | undefined;
  onStatusChange: (status: PingStatus | undefined) => void;
}

const FILTERS: { label: string; value: PingStatus | undefined }[] = [
  { label: 'All', value: undefined },
  { label: 'Awaiting pong', value: 'REQUESTED' },
  { label: 'Validated', value: 'VALIDATED' },
];

const dateFormat = new Intl.DateTimeFormat('en-US', { dateStyle: 'short', timeStyle: 'medium' });
const formatDate = (iso: string | null) => (iso ? dateFormat.format(new Date(iso)) : '—');

export function PingList({ pings, error, status, onStatusChange }: Props) {
  return (
    <section className="card">
      <div className="card-header">
        <h2>Pings</h2>
        <div className="filters" role="group" aria-label="Filter by status">
          {FILTERS.map((filter) => (
            <button
              key={filter.label}
              type="button"
              aria-pressed={filter.value === status}
              onClick={() => onStatusChange(filter.value)}
            >
              {filter.label}
            </button>
          ))}
        </div>
      </div>

      {error && (
        <p role="alert" className="error">
          Could not refresh the list: {error}
        </p>
      )}

      {pings === null ? (
        !error && <p className="hint">Loading…</p>
      ) : pings.length === 0 ? (
        <p className="hint">No pings found.</p>
      ) : (
        <>
          <table>
            <thead>
              <tr>
                <th>Message</th>
                <th>Status</th>
                <th>Created at</th>
                <th>Validated by</th>
                <th>Validated at</th>
                <th>Id</th>
              </tr>
            </thead>
            <tbody>
              {pings.map((ping) => (
                <tr key={ping.id} data-testid={`ping-${ping.id}`}>
                  <td>{ping.message}</td>
                  <td>
                    <span className={`status status-${ping.status.toLowerCase()}`}>{ping.status}</span>
                  </td>
                  <td>{formatDate(ping.createdAt)}</td>
                  <td>{ping.validatedBy ?? '—'}</td>
                  <td>{formatDate(ping.validatedAt)}</td>
                  <td>
                    <code title={ping.id}>{ping.id.slice(0, 8)}</code>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          <p className="hint">The 100 most recent. The list refreshes on its own.</p>
        </>
      )}
    </section>
  );
}