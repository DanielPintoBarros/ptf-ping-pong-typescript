# Ping-Pong over Kafka

Two NestJS microservices that talk to each other **only through Kafka events**, each with its own database and its own front end. The domain is deliberately simple (a "ping" requested on one side, a "pong" validated on the other) to keep the focus on what usually goes wrong in distributed systems: lost events, duplicates, retried requests and malformed messages.

![NestJS](https://img.shields.io/badge/NestJS-12-E0234E?logo=nestjs&logoColor=white)
![TypeScript](https://img.shields.io/badge/TypeScript-ESM-3178C6?logo=typescript&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-4.4%20(KRaft)-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-18-4169E1?logo=postgresql&logoColor=white)
![React](https://img.shields.io/badge/React-19-61DAFB?logo=react&logoColor=black)
![Angular](https://img.shields.io/badge/Angular-22-DD0031?logo=angular&logoColor=white)
![Vitest](https://img.shields.io/badge/Vitest-tests-6E9F18?logo=vitest&logoColor=white)

## The flow

```mermaid
sequenceDiagram
    actor U1 as User (ping-web)
    participant Ping as ping :3000
    participant PDB as ping_db
    participant K as Kafka
    participant Pong as pong :3001
    participant QDB as pong_db
    actor U2 as User (pong-web)

    U1->>Ping: POST /pings + Idempotency-Key
    Ping->>PDB: ping REQUESTED + outbox event (1 transaction)
    Ping-->>U1: 202 Accepted
    Ping->>K: relay publishes PingRequested to ping.events
    K->>Pong: PingRequested
    Pong->>QDB: inbox (dedup) + pong PENDING_VALIDATION
    U2->>Pong: POST /pongs/:id/validate
    Pong->>QDB: pong VALIDATED + outbox event (1 transaction)
    Pong->>K: relay publishes PongValidated to pong.events
    K->>Ping: PongValidated
    Ping->>PDB: inbox (dedup) + ping VALIDATED
```

Neither service calls the other over HTTP, and neither reads the other's database. The only agreement between them is the contracts package (`libs/contracts`).

## What this project demonstrates

| Problem | Solution | Where |
| --- | --- | --- |
| Writing to the database and publishing to Kafka is not atomic | **Transactional outbox**: the event is stored in the same transaction as the business change; right after the commit the service asks the relay to publish (with a 1 s polling as a safety net), in order, and only marks a row as published after the broker acks it | `libs/messaging/src/outbox` |
| Kafka delivers *at least once* | **Inbox / idempotent consumer**: the `eventId` is recorded in `processed_events` in the same transaction as the effect; duplicates are ignored | `libs/messaging/src/inbox` |
| Users double-click, networks resend the POST | **Idempotency-Key** on `POST /pings`; a repeat returns the same resource with `Idempotent-Replayed: true`. Validating an already validated pong is idempotent too | `apps/*/src/*/http` |
| A malformed message blocks the partition | **Dead letter topic**: invalid payloads go to `<topic>.dlq` with the reason in the headers, and consumption moves on | `libs/messaging/src/dead-letter` |
| Contracts change over time | **Versioned events** (`PingRequested` v1) with a shared envelope and a Zod schema validated on the way in; consumers route by type **and** version, and a version they do not support goes to the DLQ | `libs/contracts`, `libs/messaging/src/consumer` |
| Ordering of events for the same ping | Message key = `pingId`, so everything about one ping lands on the same partition | `libs/contracts/src/event-envelope.ts` |
| Overlapping relay cycles / broker down | The relay never overlaps cycles, stops at the first error (keeping the order) and retries on the next tick | `outbox.relay.ts` |

The reasoning behind each of these choices, the alternatives considered and the known limitations are recorded as Architecture Decision Records in [`docs/adr`](docs/adr/README.md) (in Portuguese).

Other decisions:

- **Database per service**: `ping_db` and `pong_db` live on the same local Postgres, but share no tables.
- **Versioned migrations** with TypeORM (`synchronize: false`), run when the service starts.
- **Validated configuration** with Zod at startup: a wrong variable stops the app immediately, not on the first request.
- **No CORS in the front ends**: in development, Vite / the Angular CLI proxy `/api`; in production, each image's nginx does the same, with the target taken from an environment variable.

## Stack

- **Backend**: NestJS 12 (monorepo, ESM), `@nestjs/microservices` (Kafka via kafkajs), TypeORM + PostgreSQL, Zod (Standard Schema) for HTTP, event and env validation.
- **Messaging**: Apache Kafka 4.4 in KRaft mode (no ZooKeeper), Kafka UI for inspection.
- **Front ends**: `ping-web` in React 19 + Vite; `pong-web` in Angular 22 (zoneless, signals). Each has its own `package.json`, since they deploy independently.
- **Quality**: Vitest + Testing Library, oxlint with type-aware rules, Prettier.
- **Delivery**: multi-stage Dockerfiles (Node for the APIs, nginx for the front ends) and one CI/CD pipeline per service on GitHub Actions.

## Structure

```
.
├── apps/
│   ├── ping/                  ping service: HTTP :3000 + consumer of pong.events
│   └── pong/                  pong service: HTTP :3001 + consumer of ping.events
├── libs/
│   ├── contracts/             versioned events, topics and envelope (the only agreement between services)
│   └── messaging/             outbox, inbox, dead letter and Kafka setup (no business rules)
├── test/support/              Kafka client used by the e2e tests
├── web/
│   ├── ping-web/              React: requests pings and tracks their status
│   └── pong-web/              Angular: lists pending pongs and validates them
├── docker/postgres/init.sql   creates ping_db and pong_db
├── docker-compose.yml         infra: Kafka, topic creation, Kafka UI, Postgres
├── docker-compose.apps.yml    the 4 application images on top of the infra
└── .github/workflows/         one pipeline per service, triggered only by what it uses
```

Both services follow the same domain layout: `http/` (controller and schemas), `events/` (consumer), service, repository, entity and migrations.

## Running it

**Requirements:** Node.js 26+ and Docker.

### Everything in containers

```bash
docker compose -f docker-compose.yml -f docker-compose.apps.yml up -d --build
```

### Development mode

```bash
npm install
npm run web:install          # dependencies for both front ends
npm run infra:up             # Kafka, topics, Kafka UI and Postgres

# one per terminal
npm run start:ping
npm run start:pong
npm run start:web:ping
npm run start:web:pong
```

| What | Development | Containers |
| --- | --- | --- |
| ping-web (React) | http://localhost:5173 | http://localhost:8081 |
| pong-web (Angular) | http://localhost:4200 | http://localhost:8082 |
| ping API | http://localhost:3000 | http://localhost:3000 |
| pong API | http://localhost:3001 | http://localhost:3001 |
| Kafka UI | http://localhost:8085 | http://localhost:8085 |
| Postgres | `localhost:5434` (postgres/postgres) | same |

Every variable has a default for local use (see `apps/*/src/config/env.schema.ts`), so nothing needs to be configured to run it.

## API

### ping (`:3000`)

| Method | Route | Description |
| --- | --- | --- |
| `POST` | `/pings` | Creates a ping. Requires the `Idempotency-Key` header (8 to 255 characters). Responds `202`. |
| `GET` | `/pings?status=REQUESTED\|VALIDATED` | Lists the 100 most recent, with an optional filter. |
| `GET` | `/pings/:id` | A single ping. |

### pong (`:3001`)

| Method | Route | Description |
| --- | --- | --- |
| `GET` | `/pongs?status=PENDING_VALIDATION\|VALIDATED` | Lists pongs, with an optional filter. |
| `GET` | `/pongs/:id` | A single pong. |
| `POST` | `/pongs/:id/validate` | Validates it (`{ "validatedBy": "..." }`). Repeating returns `Idempotent-Replayed: true`. |

```bash
curl -i -X POST http://localhost:3000/pings \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: 4f1c2a9e-demo' \
  -d '{"message":"hello"}'
```

Run the same command again: the ping is not duplicated and the response carries `Idempotent-Replayed: true`.

## Tests

```bash
npm test             # unit tests for the services and libs (no Docker needed)
npm run test:e2e     # e2e against real Kafka and Postgres (run npm run infra:up first)
npm run test:web     # tests for both front ends
npm run lint         # type-aware oxlint
```

The e2e tests boot the real application and talk to Kafka through `test/support/kafka-test-client.ts`. They cover: a repeated POST with the same key publishing a single event, a duplicate event having no double effect, validating twice emitting a single `PongValidated`, messages that break the contract (or aren't JSON at all) going to the DLQ, and HTTP input validation.

## CI/CD

Four independent workflows (`ping`, `pong`, `ping-web`, `pong-web`), each triggered only by changes to what that service uses:

- **Backend CI**: lint, typecheck, unit tests and e2e with Kafka and Postgres in containers on the runner itself.
- **Front-end CI**: tests and a production build (which includes the typecheck).
- **CD**: the Docker image is built on every PR and published to GitHub Container Registry only from `main`.

## Next steps

- Health checks (`@nestjs/terminus`) and a `healthcheck` in the application images.
- Retry with backoff and an attempt limit in the relay, using the existing `attempts` column.
- Observability: tracing that carries the `eventId` end to end.
- Reprocessing messages from the DLQ.
