# nestjs-outbox — Pulsar-based Transactional Outbox

A small, runnable NestJS reference implementation of the **transactional outbox
pattern**, using **PostgreSQL** (via Drizzle ORM) as the outbox store and
**Apache Pulsar** as the message broker.

> Folder name note: the directory is spelled `polar-based`, but it is
> **Pulsar**-based (Apache Pulsar). The sibling [`cdc-based/`](../cdc-based/README.md)
> folder implements the same demo the Change-Data-Capture way, with Debezium and
> Kafka. See the [root README](../README.md) for a side-by-side comparison.

---

## 1. The problem this solves

When an HTTP request has to do two things — write to the database *and* publish
an event to a broker — you cannot do both atomically. Either ordering can lose
data:

| Order | Failure mode |
|---|---|
| Commit DB, then publish | Process dies after commit → event never published. DB and broker diverge. |
| Publish, then commit DB | Transaction rolls back → consumers act on an order that does not exist. |

**The outbox pattern** removes the dual write. The request writes the business
row *and* an `outbox` row **in the same database transaction**. A separate
background poller reads pending outbox rows and publishes them to the broker.
Because the event is durably committed alongside the business data, it can never
be lost — at worst it is published more than once, which consumers handle by
being idempotent.

---

## 2. How it works in this repo

```
POST /orders
     │
     ▼
┌──────────────────────── one Postgres transaction ────────────────────────┐
│  INSERT INTO orders  (...)                                               │
│  INSERT INTO outbox  (event_type='order.created', status='pending', ...) │
└──────────────────────────────────────────────────────────────────────────┘
     │  201 Created  ← "durably queued", NOT "delivered"
     ▼
OutboxPublisherService   @Interval(OUTBOX_POLL_INTERVAL_MS, default 5s)
     │  SELECT ... WHERE status='pending' LIMIT n FOR UPDATE SKIP LOCKED
     ▼
MessageBrokerService.publish()  ──►  Pulsar topic "order.created"
     │                                    (message property eventId = outbox row id)
     ▼
UPDATE outbox SET status='published', published_at=now()
                                             │
                                             ▼
                    OrderCreatedConsumer (subscription "demo-consumer", type Shared)
                                             │
                                             ▼
                    INSERT INTO processed_events (event_id, consumer)
                    ON CONFLICT DO NOTHING          ← idempotency guard
                                             │
                    0 rows → duplicate, skip.   1 row → handle, then ack.
```

**Delivery semantics: at-least-once.** Duplicates are expected and are absorbed
by the `processed_events` table, whose primary key is `(event_id, consumer)`.
The `event_id` travels as a Pulsar message *property*, so the consumer can
de-duplicate without parsing the payload.

**`FOR UPDATE SKIP LOCKED`** is what makes the poller safe to run in multiple app
instances: each instance locks a disjoint batch of pending rows and skips rows
another instance already holds.

**Re-entrancy guard.** `OutboxPublisherService` keeps a `draining` boolean so a
slow drain cannot overlap with the next timer tick inside the same process.

---

## 3. Project layout

```
polar-based/
├── docker-compose.yml            Postgres 17 + Pulsar 4.1 standalone
├── drizzle.config.ts             drizzle-kit config (reads DATABASE_URL)
├── drizzle/
│   └── 0000_moaning_thena.sql    initial migration: orders, outbox, processed_events
└── src/
    ├── main.ts                   bootstrap + Swagger UI at /api
    ├── app.module.ts             wires ConfigModule, ScheduleModule, feature modules
    ├── db/
    │   ├── db.module.ts          @Global — provides DRIZZLE (postgres-js + drizzle)
    │   └── schema.ts             orders / outbox / processed_events tables
    ├── pulsar/
    │   └── pulsar.module.ts      @Global — provides PULSAR_CLIENT
    ├── orders/
    │   ├── orders.controller.ts  POST /orders
    │   ├── orders.service.ts     the atomic write (order + outbox row)
    │   └── dto/                  zod schemas via nestjs-zod (also drive Swagger)
    ├── outbox/
    │   ├── message-publisher.service.ts  the poller / drainer
    │   └── message-broker.service.ts     Pulsar producer cache + publish()
    └── consumers/
        └── order-created.consumer.ts     idempotent subscriber
```

### Key files, one line each

| File | Responsibility |
|---|---|
| [orders.service.ts](src/orders/orders.service.ts) | The heart of the pattern: one `db.transaction` inserting into `orders` **and** `outbox`. |
| [message-publisher.service.ts](src/outbox/message-publisher.service.ts) | `@Interval` poller; selects pending rows with `SKIP LOCKED`, publishes, marks `published`. |
| [message-broker.service.ts](src/outbox/message-broker.service.ts) | Lazily creates and caches one Pulsar producer **per event type** (topic == event type). |
| [order-created.consumer.ts](src/consumers/order-created.consumer.ts) | Subscribes on `onModuleInit`; de-dups via `processed_events`, acks / nacks. |
| [db/schema.ts](src/db/schema.ts) | Drizzle table definitions + inferred TS types. |
| [db.module.ts](src/db/db.module.ts) / [pulsar.module.ts](src/pulsar/pulsar.module.ts) | `@Global` providers exposing the `DRIZZLE` and `PULSAR_CLIENT` symbols. |

---

## 4. Database schema

**`orders`** — the business table.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid PK | `gen_random_uuid()` |
| `customer_email` | text | |
| `amount` | numeric | returned by postgres as a **string** |
| `created_at` | timestamp | `now()` |

**`outbox`** — the durable event queue.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid PK | doubles as the **event id** sent to consumers |
| `event_type` | text | e.g. `order.created` — also used as the Pulsar **topic name** |
| `payload` | jsonb | the event body |
| `status` | enum | `pending` \| `published` \| `failed` |
| `available_at` | timestamp | reserved for backoff/scheduling — **not yet read by the poller** |
| `created_at` | timestamp | |
| `published_at` | timestamp | set when the broker accepted the message |
| `last_error` | text | last publish failure message |

**`processed_events`** — consumer-side idempotency ledger.

| Column | Type | Notes |
|---|---|---|
| `event_id` | uuid | composite PK with `consumer` |
| `consumer` | text | lets several consumers process the same event independently |
| `processed_at` | timestamp | |

---

## 5. Getting it running

### Prerequisites

- Node.js 20+ (types target Node 24, TS target ES2023)
- **pnpm 10.29.2** (pinned via `packageManager` in `package.json`)
- Docker + Docker Compose

### Step 1 — start infrastructure

```bash
docker compose up -d
```

This gives you:

| Service | Host port | Notes |
|---|---|---|
| Postgres 17 | **5445** → 5432 | user / password / db are all `outbox` |
| Pulsar 4.1 standalone | **6650** | binary protocol for clients |
| Pulsar admin / HTTP | **8080** | healthcheck on `/admin/v2/brokers/health` |

Pulsar standalone takes ~20–40s to become healthy:

```bash
docker compose ps          # wait for pulsar to report (healthy)
```

> Port 8080 is a common conflict on dev machines. If something else owns it,
> remap it in `docker-compose.yml` — the app itself only needs 6650.

### Step 2 — environment

There is **no `.env.example` committed**. Create `.env` in this folder:

```dotenv
DATABASE_URL=postgres://outbox:outbox@localhost:5445/outbox
PULSAR_URL=pulsar://localhost:6650
PORT=3000
```

| Variable | Required | Default | Read by |
|---|---|---|---|
| `DATABASE_URL` | **yes** — app throws at boot without it | — | `DbModule`, `drizzle.config.ts` |
| `PULSAR_URL` | **yes** — app throws at boot without it | — | `PulsarModule` |
| `PORT` | no | `3000` | `main.ts` |
| `OUTBOX_POLL_INTERVAL_MS` | no | `5000` | `OutboxPublisherService` |
| `OUTBOX_BATCH_SIZE` | no | `10` | `OutboxPublisherService` |

`ConfigModule.forRoot({ isGlobal: true })` loads `.env` automatically for
`DATABASE_URL`, `PULSAR_URL` and `PORT`.

> ⚠️ **`OUTBOX_POLL_INTERVAL_MS` and `OUTBOX_BATCH_SIZE` are the exception.**
> They are read from `process.env` at module *load* time in
> `message-publisher.service.ts`, because the value feeds the `@Interval(...)`
> decorator, which is evaluated while the module is being imported — before
> `ConfigModule` has parsed `.env`. Putting them in `.env` will **not** take
> effect. Export them in the real process environment instead:
>
> ```bash
> OUTBOX_POLL_INTERVAL_MS=1000 OUTBOX_BATCH_SIZE=50 pnpm start:dev
> ```

### Step 3 — install and migrate

```bash
pnpm install
pnpm exec drizzle-kit migrate      # applies drizzle/0000_moaning_thena.sql
```

> There are **no `db:*` npm scripts yet**; call `drizzle-kit` through
> `pnpm exec`. Adding `"db:generate": "drizzle-kit generate"` and
> `"db:migrate": "drizzle-kit migrate"` to `package.json` is a good first PR.
> `drizzle-kit` reads `DATABASE_URL` from the environment, so on a shell that
> does not auto-load `.env`, prefix the command:
>
> ```bash
> DATABASE_URL=postgres://outbox:outbox@localhost:5445/outbox pnpm exec drizzle-kit migrate
> ```

### Step 4 — run the app

```bash
pnpm start:dev        # watch mode
# or
pnpm start            # one-shot
# or
pnpm build && pnpm start:prod
```

On boot the app prints `Swagger UI: http://localhost:3000/api`.

---

## 6. Trying it out

Create an order:

```bash
curl -X POST http://localhost:3000/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerEmail":"ada@example.com","amount":49.99}'
```

Response (`201`):

```json
{
  "id": "3f1c9d5e-0d2a-4d5c-9a6e-7f8b1c2d3e4f",
  "customerEmail": "ada@example.com",
  "amount": "49.99",
  "createdAt": "2026-08-29T12:34:56.000Z"
}
```

Within one poll interval (≤5s by default) the logs show the full round trip:

```
[MessageBrokerService]  Published order.created: {"orderId":"3f1c...","customerEmail":"ada@example.com","amount":"49.99"}
[OrderCreatedConsumer]  Received order.created (event 8c2d...): {"orderId":"3f1c...", ...}
```

Inspect the tables at any time:

```bash
docker exec -it nestjs-outbox-db psql -U outbox -d outbox \
  -c "select id, event_type, status, published_at, last_error from outbox order by created_at desc limit 10;"

docker exec -it nestjs-outbox-db psql -U outbox -d outbox \
  -c "select * from processed_events;"
```

Swagger UI — schemas generated from the zod DTOs via `nestjs-zod` — lives at
<http://localhost:3000/api>.

### Demonstrating the failure path

`message-publisher.service.ts` has a commented-out `throw new Error('Dummy error')`
immediately after the publish call. Uncomment it to watch a publish be recorded
as a failure: the row keeps `status='pending'`, gets a `last_error`, and is
retried on the next tick. That is the intended way to eyeball retry behaviour.

---

## 7. Design decisions worth knowing

- **Topic == event type.** `MessageBrokerService.publish()` uses `eventType`
  directly as the Pulsar topic, so `order.created` events land on the
  `order.created` topic. Producers are cached in a
  `Map<string, Promise<Producer>>` so each topic gets exactly one producer,
  created lazily on first use.
- **Symbols as DI tokens.** `DRIZZLE` and `PULSAR_CLIENT` are `Symbol`s exported
  from their modules and injected with `@Inject(...)`. Both modules are
  `@Global()`, so feature modules do not need to import them.
- **Validation via zod, not class-validator.** DTOs are built with
  `createZodDto` from `nestjs-zod`; `ZodValidationPipe` is registered globally as
  `APP_PIPE` in `app.module.ts`, and `cleanupOpenApiDoc` in `main.ts` tidies the
  generated OpenAPI document.
- **`amount` is a string on the way out.** Postgres `numeric` is returned as a
  string by `postgres-js` to avoid float precision loss; the service writes
  `dto.amount.toFixed(2)`. Do not parse it into a float downstream.
- **Consumer subscription type is `Shared`**, so several app instances can share
  the load. Ordering is *not* guaranteed under `Shared` — if you need per-order
  ordering, switch to `KeyShared` and set a partition key on send.
- **Nack on failure.** A handler exception triggers `negativeAcknowledge`, so
  Pulsar redelivers. The `processed_events` insert lives inside the same
  transaction as the handling logic, so a failed handler leaves no ledger row and
  the redelivery is genuinely reprocessed rather than skipped as a duplicate.

---

## 8. Known gaps / good next tasks

This is a teaching demo, not production code. The following are deliberately
unfinished and form the natural backlog for whoever picks this up:

1. **Publishing happens inside the DB transaction.** `drain()` opens one
   transaction and publishes to Pulsar inside it. If the transaction fails to
   commit *after* a successful publish, the row stays `pending` and is published
   again. That is consistent with at-least-once delivery (the consumer de-dups),
   but it also holds a DB transaction and row locks open for the whole duration
   of the broker call. Consider: claim rows in a short transaction, publish
   outside it, then mark them published.
2. **The `failed` status is never used.** Failures only write `last_error`; the
   row stays `pending` and retries forever. There is no attempt counter and no
   dead-letter path.
3. **`available_at` is written but never read.** It exists so retries can be
   backed off (`WHERE status='pending' AND available_at <= now()`), but the
   poller does not filter on it. Wiring up exponential backoff is the obvious
   companion to item 2.
4. **No ordering guarantee in the batch.** The select has no `ORDER BY` — `asc`
   is imported in the publisher but unused. Add `.orderBy(asc(outbox.createdAt))`
   if you want rough FIFO.
5. **No index on the polling predicate.** Add a partial index such as
   `CREATE INDEX ON outbox (available_at) WHERE status = 'pending';` before this
   table grows.
6. **`processed_events` grows forever.** It needs a retention / pruning job.
7. **No tests.** Jest is configured (`*.spec.ts` under `src/`) but no spec files
   exist, and `test/jest-e2e.json` referenced by `pnpm test:e2e` is missing.
8. **No graceful shutdown.** The Pulsar client, producers and consumer are never
   closed. Implement `OnModuleDestroy` and call `app.enableShutdownHooks()`.
9. **No `.env.example`** — see §5 step 2 for the contents to commit.
10. ~~**`cdc-based/` is empty**~~ — **done.** The CDC/Debezium counterpart now
    lives in [`../cdc-based`](../cdc-based/README.md): the same order flow with
    Debezium tailing the Postgres WAL into Kafka instead of a poller. Reading
    the two together shows exactly which parts of this folder CDC removes.

---

## 9. Command reference

| Command | What it does |
|---|---|
| `docker compose up -d` | Start Postgres + Pulsar |
| `docker compose down -v` | Stop and **delete** the Postgres volume |
| `pnpm install` | Install dependencies |
| `pnpm exec drizzle-kit generate` | Generate a new migration from `src/db/schema.ts` |
| `pnpm exec drizzle-kit migrate` | Apply migrations |
| `pnpm start:dev` | Run in watch mode |
| `pnpm build` / `pnpm start:prod` | Compile to `dist/`, run the compiled output |
| `pnpm lint` | ESLint with `--fix` |
| `pnpm format` | Prettier over `src/` and `test/` |
| `pnpm test` | Jest (no specs yet) |

---

## 10. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| Boot error mentioning `DATABASE_URL` or `PULSAR_URL` | `getOrThrow` failed — `.env` is missing or not in this directory. |
| `relation "orders" does not exist` | Migrations were not applied — run `pnpm exec drizzle-kit migrate`. |
| Connection refused on 6650 | Pulsar standalone is still starting. Check `docker compose ps` for `(healthy)`. |
| Port 8080 already allocated | Remap Pulsar's admin port in `docker-compose.yml`. |
| Rows stuck at `status='pending'` with a `last_error` | The broker rejected the publish. Read `last_error`; see §8 items 2–3. |
| `OUTBOX_POLL_INTERVAL_MS` seems ignored | It is not read from `.env` — export it in the shell. See §5 step 2. |
| `pulsar-client` fails to build on install | It ships a native addon. `pnpm-workspace.yaml` already allow-lists it under `onlyBuiltDependencies`; make sure build scripts are approved (`pnpm approve-builds`). |
