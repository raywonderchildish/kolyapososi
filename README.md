# Customers anonymisation demo

Simple Node.js/TypeScript setup with two entrypoints:

- `src/app.ts` generates random customers into `customers`
- `src/sync.ts` copies and anonymises customers into `customers_anonymised`

## Prerequisites

- Node.js 18+
- MongoDB available and reachable; collections are created on first write.

## Setup

1. Copy env template and set your connection string:
   ```bash
   cp .env.example .env
   # set DB_URI inside .env
   ```
2. Install dependencies:
   ```bash
   npm install
   ```

## Running

- Generate traffic:
  ```bash
  npm run start:app
  ```
- Realtime sync (change streams with resume token stored in `sync_state`):
  ```bash
  npm run start:sync
  ```
- Full reindex (one-shot copy in batches of 1000, then exit):
  ```bash
  npm run start:sync:full
  ```

## Implementation notes

- Anonymisation: deterministic base62 (a-zA-Z0-9) 8-char tokens from a SHA-256 hash; replaces `firstName`, `lastName`, email local part, `address.line1`, `address.line2`, `address.postcode`; other fields stay intact.
- Realtime mode: uses `fullDocument: 'updateLookup'`, listens to insert/update/replace; batches 1000 or 1s; writes via `bulkWrite` with `replaceOne+upsert`; only after a successful write is the change-stream resume token persisted.
- State: resume token stored in `sync_state` under `_id: customers_sync_state`; buffered operations are flushed on threshold, timer, or shutdown signal.
- Full reindex: iterates `customers` sorted by `_id` in batches of 1000, anonymises, and upserts into `customers_anonymised`; can run alongside realtime because writes are idempotent.

## Formatting

Run prettier:

```bash
npm run format
```

## Local and optional Docker usage

- MongoDB is assumed running; for local dev install dependencies (`npm install`), set `DB_URI` in `.env`, then run `npm run start:app` to generate data and `npm run start:sync` (or `npm run start:sync:full`). Change streams require a replica set: start mongod with `--replSet rs0`, run `mongosh --eval "rs.initiate()"`, and set `DB_URI` like `mongodb://localhost:27017/customers?replicaSet=rs0`.
- Docker is optional: `docker compose up -d mongo mongo-init-replica` to start MongoDB as a single-node replica set; to also run the app container use `docker compose --profile app up`. The compose file sets `DB_URI` to reach the `mongo` service; override the `command` if you prefer `start:app` or `start:sync:full`.
