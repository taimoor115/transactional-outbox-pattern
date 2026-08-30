# cdc-based — CDC Transactional Outbox with NestJS, Debezium and Kafka

A runnable, deliberately small reference implementation of the **CDC-based
transactional outbox**: two NestJS services (`order-service`, `inventory-service`),
**PostgreSQL** (Drizzle ORM), **Debezium** running inside **Kafka Connect**, and
**Apache Kafka** — all wired together on one Docker network.

> This is the sibling of [`../polar-based`](../polar-based/README.md), which
> solves the same problem with a **polling** relay and Apache Pulsar. Read them
> together — the interesting part is what CDC lets you *delete*.

---

## 1. The problem, and the two ways to solve it

An HTTP request often has to do two things: write to the database **and** publish
an event. You cannot do both atomically — there is no transaction that spans
Postgres and Kafka.

| Order of operations | Failure mode |
|---|---|
| Commit DB, then publish | Process dies after the commit → event is never published. The DB and the broker diverge, silently. |
| Publish, then commit DB | Transaction rolls back → consumers act on an order that does not exist. |

**The outbox pattern** removes the dual write. The request writes the business
row *and* an `outbox` row **in the same transaction**. Something else moves those
rows to the broker afterwards. That "something else" is the only thing the two
variants disagree about:

| | `polar-based` — **polling relay** | `cdc-based` — **log tailing (this folder)** |
|---|---|---|
| Who moves the event | Your app: a `@Interval` poller with `SELECT ... FOR UPDATE SKIP LOCKED` | **Debezium**, reading the Postgres write-ahead log |
| Latency | one poll interval (5s by default) | **milliseconds** — no waiting, the WAL is pushed |
| Producer-side code | poller + broker client + producer cache + retry + status columns | **none at all** — the service has no broker dependency |
| Extra DB load | a `SELECT` every interval forever, even when idle | **zero** — nothing polls |
| Outbox columns | `status`, `available_at`, `published_at`, `last_error` | none of them; rows are insert-only |
| Who owns retry | you (and you must build backoff and dead-lettering) | Kafka Connect: it stores its own offsets and resumes |
| Ordering | none unless you add `ORDER BY` | **WAL order**, per Kafka key |
| Moving parts to operate | app + broker | app + broker + **Kafka Connect + a replication slot** |
| Delivery semantics | at-least-once | **also at-least-once** — you still need an idempotent consumer |

> **The honest trade-off.** CDC deletes application code and replaces it with
> infrastructure you have to run and watch. It is not "free" — see §8.

---

## 2. How it works here

```
POST /orders                                            order-service :3000
     │
     ▼
┌──────────────── ONE Postgres transaction (database: orders) ────────────────┐
│  INSERT INTO orders (id, customer_email, sku, quantity, amount)             │
│  INSERT INTO outbox (aggregatetype='order',                                 │
│                      aggregateid=<order id>,                                │
│                      type='OrderCreated',                                   │
│                      payload='{"orderId":...,"sku":...,"quantity":...}')    │
└─────────────────────────────────────────────────────────────────────────────┘
     │  201 Created.  order-service is now DONE.
     │  No producer. No poller. No status column to update.
     ▼
Postgres write-ahead log
     │  logical replication, `pgoutput` decoder, slot `order_outbox_slot`
     ▼
Debezium PostgresConnector  (running inside Kafka Connect :8083)
     │  Outbox Event Router SMT:
     │    - throws away the CDC envelope (before/after/op/source)
     │    - routes by `aggregatetype`  ->  topic name
     │    - lifts `payload` to be the message value
     ▼
Kafka topic  outbox.event.order
     │    key     = aggregateid       (the order id -> per-order ordering)
     │    value   = the payload, verbatim JSON
     │    header  id        = the outbox row uuid   <- idempotency key
     │    header  eventType = 'OrderCreated'
     ▼
OrderCreatedConsumer  (kafkajs, groupId 'inventory-service')  :3001
     │
     ▼
┌────────────── ONE Postgres transaction (database: inventory) ───────────────┐
│  INSERT INTO processed_events (event_id, consumer) ON CONFLICT DO NOTHING   │
│      0 rows -> duplicate delivery, return without touching stock            │
│      1 row  -> first time, carry on:                                        │
│  UPDATE inventory SET available = available - qty,                          │
│                       reserved  = reserved  + qty                           │
│  WHERE sku = ... AND available >= qty                                       │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Two databases, one Postgres container.** `orders` and `inventory` are separate
databases. Debezium is pointed at `orders` only. The two services share nothing
but the Kafka topic — which is the whole point of the exercise.

---

## 3. Project layout

```
cdc-based/
├── docker-compose.yml               postgres + kafka + connect + kafka-ui on network `cdc-net`
├── postgres/init/01-databases.sql   creates the `inventory` database on first boot
├── debezium/
│   └── order-outbox-connector.json  the connector you POST to Kafka Connect
│
├── order-service/                   :3000  — the producer
│   ├── drizzle.config.ts
│   └── src/
│       ├── main.ts                  bootstrap + Swagger at /api
│       ├── app.module.ts            ConfigModule + DbModule + OrdersModule. That's it.
│       ├── db/
│       │   ├── db.module.ts         @Global — provides DRIZZLE
│       │   └── schema.ts            orders + outbox (Debezium-shaped columns)
│       └── orders/
│           ├── orders.controller.ts POST /orders, GET /orders/:id
│           ├── orders.service.ts    ★ the atomic write — the entire pattern
│           └── dto/                 zod schemas via nestjs-zod (also drive Swagger)
│
└── inventory-service/               :3001  — the consumer
    └── src/
        ├── db/schema.ts             inventory + processed_events
        ├── kafka/kafka.module.ts    @Global — provides KAFKA_CLIENT (kafkajs)
        └── inventory/
            ├── order-created.consumer.ts ★ idempotent subscriber
            ├── inventory.service.ts      seed + reserve()
            └── inventory.controller.ts   GET /inventory
```

### Key files, one line each

| File | Responsibility |
|---|---|
| [order-service/src/orders/orders.service.ts](order-service/src/orders/orders.service.ts) | One `db.transaction`, two inserts. **Read this first** — it is the pattern. |
| [order-service/src/db/schema.ts](order-service/src/db/schema.ts) | The outbox column names Debezium's SMT expects, and why the polling-era columns are gone. |
| [debezium/order-outbox-connector.json](debezium/order-outbox-connector.json) | Replaces the entire relay from `polar-based`. Explained line by line in §5.4. |
| [inventory-service/src/inventory/order-created.consumer.ts](inventory-service/src/inventory/order-created.consumer.ts) | kafkajs consumer; claims the event id, then reserves stock, in one transaction. |
| [inventory-service/src/kafka/kafka.module.ts](inventory-service/src/kafka/kafka.module.ts) | `@Global` provider for `KAFKA_CLIENT` — the mirror image of `PulsarModule`. |
| [docker-compose.yml](docker-compose.yml) | All five containers, one named network, and the `wal_level=logical` flag that makes CDC possible. |

**Notice what is missing** compared with `polar-based`: no `outbox/` folder, no
`message-publisher.service.ts`, no `message-broker.service.ts`, no
`@nestjs/schedule`. Under CDC the relay is not your code.

---

## 4. Database schema

### `orders` database (watched by Debezium)

**`orders`** — the business table.

| Column | Type | Notes |
|---|---|---|
| `id` | uuid PK | `gen_random_uuid()` |
| `customer_email` | text | |
| `sku` | text | what is being bought |
| `quantity` | integer | how many units to reserve |
| `amount` | numeric | `quantity * 19.99`; postgres returns it as a **string** |
| `created_at` | timestamp | |

**`outbox`** — insert-only. Every column name here is chosen to match the
Debezium Outbox Event Router configuration.

| Column | Type | What Debezium does with it |
|---|---|---|
| `id` | uuid PK | becomes the Kafka header **`id`** — the consumer's idempotency key |
| `aggregatetype` | text | `'order'` → picks the topic **`outbox.event.order`** |
| `aggregateid` | text | the order id → becomes the Kafka **message key** |
| `type` | text | `'OrderCreated'` → Kafka header **`eventType`** |
| `payload` | jsonb | becomes the Kafka **message value**, verbatim |
| `created_at` | timestamp | audit only; Debezium ignores it |

> **Column names are lowercase and unquoted on purpose.** The SMT config refers
> to them as `aggregatetype`, `aggregateid` etc. If you camelCase them in
> Postgres, the connector will fail to find them.

> **What is gone:** `status`, `available_at`, `published_at`, `last_error`.
> `polar-based` needs those because the application tracks its own publishing
> progress. Here Kafka Connect tracks it, in its own `_connect_offsets` topic.

### `inventory` database (Debezium never touches it)

**`inventory`**

| Column | Type | Notes |
|---|---|---|
| `sku` | text PK | seeded with `WIDGET-1` (100), `GADGET-2` (50), `GIZMO-3` (10) |
| `available` | integer | sellable stock |
| `reserved` | integer | claimed by an order |
| `updated_at` | timestamp | |

**`processed_events`** — the idempotency ledger.

| Column | Type | Notes |
|---|---|---|
| `event_id` | uuid | composite PK with `consumer`; this is the outbox row's `id` |
| `consumer` | text | `'inventory-order-created'` — lets other consumers process the same event independently |
| `processed_at` | timestamp | |

---

## 5. Getting it running

### Prerequisites

- Docker + Docker Compose
- Node.js 20+
- **pnpm 10.29.2** (pinned via `packageManager`)
- `curl`; `jq` is optional but makes the connector output readable

Everything below is run **by you**, in order. All paths are relative to
`cdc-based/`.

> ⚠️ **On Windows PowerShell**, the blocks below are written for bash. Two
> things do not carry over:
>
> | bash | Windows PowerShell 5.1 |
> |---|---|
> | `a && b` | `a; if ($?) { b }` — or just run the two commands on separate lines |
> | `cp .env.example .env` | `Copy-Item .env.example .env` (`cp` is an alias, so it also works) |
> | `curl ...` | `curl.exe ...` — plain `curl` is an alias for `Invoke-WebRequest`, which does **not** understand `-X`, `-H` or `--data @file` |
>
> Everything else — `docker`, `pnpm`, `docker exec` — is identical. Git Bash or
> WSL runs the blocks verbatim if you prefer.

---

### 5.1 — Start the infrastructure

```bash
cd cdc-based
docker compose up -d
docker compose ps
```

Wait until `cdc-postgres` and `cdc-kafka` say `(healthy)` — `cdc-connect` will
not start before they do.

This gives you five containers on one network called **`cdc-net`**:

| Container | Image | Host port | In-network address |
|---|---|---|---|
| `cdc-postgres` | postgres:17-alpine | **5433** | `postgres:5432` |
| `cdc-kafka` | apache/kafka:3.9.0 (KRaft) | **9092** | `kafka:29092` |
| `cdc-connect` | quay.io/debezium/connect:3.0.0.Final | **8083** | `connect:8083` |
| `cdc-kafka-ui` | provectuslabs/kafka-ui | **8085** | — |

Inspect the network for yourself:

```bash
docker network inspect cdc-net
```

> ⚠️ **The dual-listener thing.** A Kafka broker tells clients where to
> reconnect. `cdc-kafka` advertises **two** addresses: `kafka:29092` for other
> containers and `localhost:9092` for programs on your laptop. `connect` uses
> the first; your NestJS services use the second. Mixing them up is the single
> most common Kafka-in-Docker failure.

> ⚠️ **`wal_level=logical`.** Look at the `command:` block for `postgres` in
> `docker-compose.yml`. Without it Postgres does not write enough into the WAL
> for Debezium to reconstruct rows, and the connector dies on startup. Verify:
> ```bash
> docker exec -it cdc-postgres psql -U outbox -d orders -c "show wal_level;"
> # wal_level
> # -----------
> #  logical
> ```

Ports 5433 / 8085 were chosen so this stack can run at the same time as
`../polar-based` (5445 / 8080).

---

### 5.2 — order-service: install, migrate, run

```bash
cd order-service
cp .env.example .env
pnpm install
pnpm db:generate     # turns src/db/schema.ts into drizzle/0000_*.sql
pnpm db:migrate      # applies it to the `orders` database
pnpm start:dev
```

It prints `Swagger UI: http://localhost:3000/api`.

> The Nest project files are committed rather than generated, so you do not have
> to scaffold anything. For reference, the equivalent command would have been
> `pnpm dlx @nestjs/cli new order-service --package-manager pnpm --skip-git`
> followed by installing `@nestjs/config @nestjs/swagger drizzle-orm postgres
> nestjs-zod zod` and `-D drizzle-kit dotenv`.

### 5.3 — inventory-service: same, in a second terminal

```bash
cd inventory-service
cp .env.example .env
pnpm install
pnpm db:generate
pnpm db:migrate
pnpm start:dev
```

It prints `Swagger UI: http://localhost:3001/api`, seeds the three SKUs, and
logs `Subscribed to outbox.event.order as group "inventory-service"`.

At this point it sits there consuming nothing, because no connector exists yet.
That is the next step.

> **Why the consumer creates the topic itself.** Normally Debezium creates
> `outbox.event.order` when it publishes the first message — but this service
> starts *before* any order exists, and kafkajs **crashes** with
> `UNKNOWN_TOPIC_OR_PARTITION` if you subscribe to a topic that is not there.
> So `ensureTopicExists()` in
> [order-created.consumer.ts](inventory-service/src/inventory/order-created.consumer.ts)
> calls the admin API first. It is idempotent, and `waitForLeaders: true` stops
> the subscribe from racing the leader election. Real systems create topics
> deliberately instead of letting services do it.

---

### 5.4 — Register the Debezium connector

This is the step that has no equivalent in `polar-based`: instead of writing a
relay, you **configure** one.

```bash
cd cdc-based
curl -s -X POST -H 'Content-Type: application/json' \
  --data @debezium/order-outbox-connector.json \
  http://localhost:8083/connectors | jq
```

Check it came up:

```bash
curl -s http://localhost:8083/connectors/order-outbox-connector/status | jq
```

You want `"connector": {"state": "RUNNING"}` **and** `"tasks": [{"state": "RUNNING"}]`.
A task can be `FAILED` while the connector says `RUNNING` — always read both.

#### The connector config, line by line

**Where to read from:**

| Setting | Meaning |
|---|---|
| `connector.class` | `PostgresConnector` — Debezium has one per database engine. |
| `plugin.name: pgoutput` | The logical-decoding plugin. `pgoutput` ships inside Postgres, so no extension to install. |
| `database.hostname: postgres` | The **container name on `cdc-net`**, not `localhost`. Connect runs inside the network. |
| `database.dbname: orders` | Only this database. `inventory` is invisible to Debezium. |

**What to capture:**

| Setting | Meaning |
|---|---|
| `topic.prefix: cdc` | Namespace for raw CDC topics. You will not see it here, because the SMT rewrites the topic name — but Connect requires it. |
| `table.include.list: public.outbox` | Capture the outbox table and nothing else. The `orders` table is never streamed. |
| `slot.name` / `publication.name` | The Postgres **replication slot** and **publication** Debezium creates. The slot is the server-side bookmark of how far Debezium has read. |
| `publication.autocreate.mode: filtered` | Let Debezium create the publication itself, covering only the included tables. |
| `snapshot.mode: initial` | On first start, read existing outbox rows too, then switch to streaming. Any orders you created before registering the connector will still be delivered. |
| `tombstones.on.delete: false` | We never delete outbox rows, and we do not want null-valued tombstone messages. |

**The Outbox Event Router — the interesting part:**

| Setting | Meaning |
|---|---|
| `transforms.outbox.type: ...EventRouter` | Debezium's built-in outbox transform. Without it you would get the raw CDC envelope (`{"before":…,"after":…,"op":"c","source":…}`) and would have to unwrap it in TypeScript. |
| `route.by.field: aggregatetype` | Which column decides the destination topic. |
| `route.topic.replacement: outbox.event.${routedByValue}` | The template. `aggregatetype='order'` → `outbox.event.order`. Add an `aggregatetype='customer'` row tomorrow and `outbox.event.customer` appears with no code change. |
| `table.field.event.id: id` | Which column becomes the `id` **header**. This is your idempotency key. |
| `table.field.event.key: aggregateid` | Which column becomes the Kafka **message key** — so all events for one order land on one partition, in order. |
| `table.field.event.payload: payload` | Which column becomes the message **value**. |
| `table.expand.json.payload: true` | Emit the jsonb payload as a real JSON object instead of a JSON-encoded string. |
| `table.fields.additional.placement: type:header:eventType` | Copy the `type` column into a header called `eventType`. |

**Serialization:**

| Setting | Meaning |
|---|---|
| `key.converter: StringConverter` | The key is already a uuid string; do not JSON-quote it. |
| `value.converter.schemas.enable: false` | Emit plain readable JSON instead of Connect's verbose `{"schema":…,"payload":…}` wrapper. |

---

## 6. Trying it out

### Create an order

```bash
curl -X POST http://localhost:3000/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerEmail":"ada@example.com","sku":"WIDGET-1","quantity":2}'
```

Response (`201`):

```json
{
  "id": "3f1c9d5e-0d2a-4d5c-9a6e-7f8b1c2d3e4f",
  "customerEmail": "ada@example.com",
  "sku": "WIDGET-1",
  "quantity": 2,
  "amount": "39.98",
  "createdAt": "2026-08-30T12:34:56.000Z"
}
```

Almost immediately — no poll interval to wait for — `inventory-service` logs:

```
[OrderCreatedConsumer] <- outbox.event.order[0] offset=0 key=3f1c9d5e-... eventType=OrderCreated id=8c2d...
[InventoryService]     Reserved 2 x WIDGET-1 (available now 98, reserved 2)
```

### Confirm the effect

```bash
curl -s http://localhost:3001/inventory | jq
```

---

## 7. Watching every hop — how to *see* CDC working

Do these in order after creating an order. This is the part worth spending time
on: each command shows the event at a different stage of its journey.

**1. The atomic write — the row your app produced**

```bash
docker exec -it cdc-postgres psql -U outbox -d orders \
  -c "select id, aggregatetype, aggregateid, type, payload from outbox order by created_at desc limit 5;"
```

**2. The replication slot — proof Debezium is attached to the WAL**

```bash
docker exec -it cdc-postgres psql -U outbox -d orders \
  -c "select slot_name, plugin, active, confirmed_flush_lsn from pg_replication_slots;"
```

`active = t` means Connect is currently streaming. `confirmed_flush_lsn` is how
far it has acknowledged — this is CDC's equivalent of `status='published'`, and
it lives in Postgres rather than in your table.

**3. The connector**

```bash
curl -s http://localhost:8083/connectors/order-outbox-connector/status | jq
```

**4. The Kafka message — the best view is the UI**

Open **<http://localhost:8085>** → *Topics* → **`outbox.event.order`** →
*Messages*. Expand a message and you will see the key, the value, and the two
headers (`id`, `eventType`). Compare `id` with the `outbox.id` from step 1 —
they are the same uuid.

Same thing from the CLI:

```bash
docker exec -it cdc-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 \
  --topic outbox.event.order \
  --from-beginning \
  --property print.key=true \
  --property print.headers=true
```

List every topic Debezium and Connect created:

```bash
docker exec -it cdc-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 --list
```

**5. Consumer progress and lag**

Kafka UI → *Consumers* → `inventory-service`. Or:

```bash
docker exec -it cdc-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:29092 --describe --group inventory-service
```

`LAG 0` means the consumer has caught up.

**6. The result, and the idempotency ledger**

```bash
docker exec -it cdc-postgres psql -U outbox -d inventory -c "select * from inventory;"
docker exec -it cdc-postgres psql -U outbox -d inventory -c "select * from processed_events;"
```

---

### 7.1 Prove idempotency (deliberately deliver the same event twice)

1. Stop `inventory-service` (Ctrl-C). A consumer group's offsets cannot be reset
   while a member is live.
2. Rewind the group to the start of the topic:

```bash
docker exec -it cdc-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:29092 \
  --group inventory-service \
  --topic outbox.event.order \
  --reset-offsets --to-earliest --execute
```

3. Start it again (`pnpm start:dev`).

Every event is redelivered, and the log shows:

```
[OrderCreatedConsumer] Duplicate delivery of event 8c2d... — already processed, skipping.
```

`GET /inventory` is **unchanged**. That is the consumer-side half of the pattern
doing its job — and it is why CDC is at-least-once, not exactly-once.

### 7.2 Prove durability (the actual payoff)

1. Kill the relay: `docker compose stop connect`
2. Create two more orders. **They still succeed** — `order-service` does not know
   Kafka exists, so a broker outage cannot fail a request.
3. Check `outbox` in Postgres: the rows are there, waiting in the WAL.
4. Bring it back: `docker compose start connect`
5. Both events appear in Kafka and are consumed within seconds.

Nothing was lost, and there is not one line of retry code in `order-service`.
In `polar-based` the equivalent resilience is the `status`/`last_error` columns
plus the poller's retry loop — code you have to write, test and operate.

---

## 8. Design decisions worth knowing

- **The outbox row is never updated or deleted.** Debezium reacts to the WAL
  record of the INSERT, not to the row's continued existence. You could
  `DELETE` the row in the very same transaction and the event would still be
  published — a real trick used to keep the table empty. This demo keeps rows so
  you can `select` them, and leaves pruning as an exercise (§9).
- **The message key is the aggregate id.** Kafka guarantees ordering within a
  partition, and the same key always hashes to the same partition. So all events
  for one order are ordered relative to each other, while different orders
  process in parallel. Ordering is *not* global.
- **Still at-least-once.** People assume CDC gives exactly-once. It does not.
  Connect can replay from its last committed offset after a crash, and the
  consumer can die between handling and committing. `processed_events` is not
  optional.
- **The claim and the work share one transaction.** In
  `order-created.consumer.ts`, the `processed_events` insert and the stock
  update commit together. If the stock update throws, the ledger row rolls back
  too, so the redelivery is a genuine retry rather than a skipped duplicate.
- **Throwing from `eachMessage` is the Kafka "nack".** kafkajs will not commit
  the offset, so the message is redelivered. There is no explicit ack API the
  way Pulsar has one.
- **`fromBeginning: true` only applies once.** It is used the first time a
  consumer group is ever seen. After that Kafka has a committed offset and
  resumes from it — which is why §7.1 needs an explicit offset reset.
- **The replication slot is server-side state.** It lives in Postgres and
  survives Connect restarts. It is also a liability: see §9.
- **`order-service` has no broker dependency.** Check its `package.json`. No
  `kafkajs`. That absence is the clearest single expression of what CDC buys you.

---

## 9. Known gaps / good next tasks

This is a teaching demo, not production code.

1. **The replication slot grows the WAL if Connect is down for a long time.**
   Postgres cannot recycle WAL segments a slot has not confirmed. A forgotten
   inactive slot is a classic way to fill a production disk. Monitor
   `pg_replication_slots` and drop slots you no longer use.
2. **No outbox pruning.** The table grows forever. Either `DELETE` in the same
   transaction as the insert, or run a periodic `DELETE FROM outbox WHERE
   created_at < now() - interval '7 days'`.
3. **`processed_events` grows forever** too, and needs the same treatment.
4. **No dead-letter queue.** A message that always throws blocks its partition
   forever. Configure Connect's `errors.tolerance` / a DLQ topic, and add a
   consumer-side attempt counter.
5. **No schema registry.** Payloads are plain JSON with no contract. Avro or
   Protobuf plus a registry is the usual next step.
6. **Single-node Kafka, replication factor 1.** Fine for a laptop, unsafe
   anywhere else.
7. **Credentials are in plaintext** in `docker-compose.yml` and the connector
   JSON. Use Connect's config providers for real deployments.
8. **No tests.** Neither service has a spec file.
9. **Oversell is silently dropped.** `reserve()` logs a warning and moves on if
   stock is insufficient. A real system would emit an `OrderRejected` event —
   which, pleasingly, would be another outbox row.

---

## 10. Command reference

| Command | What it does |
|---|---|
| `docker compose up -d` | Start all five containers on `cdc-net` |
| `docker compose ps` | Check health |
| `docker compose logs -f connect` | Watch Debezium — where connector errors show up |
| `docker compose down` | Stop everything, keep the data |
| `docker compose down -v` | Stop and **delete** the Postgres volume and Kafka state |
| `docker network inspect cdc-net` | See which containers are on the network |
| `pnpm install` | Install one service's dependencies |
| `pnpm db:generate` | Generate a migration from `src/db/schema.ts` |
| `pnpm db:migrate` | Apply migrations |
| `pnpm db:studio` | Browse the database in a UI |
| `pnpm start:dev` | Run a service in watch mode |
| `curl -X POST --data @debezium/order-outbox-connector.json -H 'Content-Type: application/json' :8083/connectors` | Register the connector |
| `curl :8083/connectors` | List connectors |
| `curl :8083/connectors/order-outbox-connector/status` | Connector + task state |
| `curl -X DELETE :8083/connectors/order-outbox-connector` | Remove the connector (leaves the replication slot behind) |

---

## 11. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| Connector task `FAILED` mentioning `wal_level` | Postgres is not running with `wal_level=logical`. Check the `command:` block, then `docker compose down -v && docker compose up -d`. |
| `Connection refused` posting to `:8083` | `cdc-connect` is still starting. `docker compose logs -f connect` and wait for `Kafka Connect started`. |
| Connector RUNNING but topic `outbox.event.order` never appears | No outbox rows yet. Topics are created on first message. Create an order. |
| Topic appears but is named `cdc.public.outbox` | The `transforms.*` block did not apply. Delete the connector, fix the JSON, re-register. |
| Message value is a **string** of JSON, not an object | `transforms.outbox.table.expand.json.payload` is missing or the `payload` column is `text` rather than `jsonb`. |
| Consumer sees nothing, no errors | Wrong broker address. From your host it must be `localhost:9092`, never `kafka:29092`. |
| `There is no leader for this topic-partition` on first start | Kafka was still electing. kafkajs retries; wait a few seconds. |
| `KafkaJSProtocolError: This server does not host this topic-partition` (`UNKNOWN_TOPIC_OR_PARTITION`) and the process exits | The topic did not exist when the consumer subscribed. `ensureTopicExists()` now creates it at boot — make sure you are on the current code. If it still happens, Kafka is not reachable at all: check `KAFKA_BROKERS=localhost:9092` in `.env` and that `cdc-kafka` is `(healthy)`. |
| `TimeoutNegativeWarning: -17880... is a negative number` | Harmless kafkajs-on-Node-24 warning about an internal timer. Ignore it. |
| `replication slot "order_outbox_slot" already exists` | Left over from a previous connector. `select pg_drop_replication_slot('order_outbox_slot');` |
| `relation "orders" does not exist` | Migrations not applied — `pnpm db:generate && pnpm db:migrate`. |
| Boot error about `DATABASE_URL` / `KAFKA_BROKERS` | `getOrThrow` failed — you did not `cp .env.example .env`. |
| Events replay every restart | You are resetting offsets, or the consumer group id changed. Offsets are per group. |
| Port 5433 / 9092 / 8085 already allocated | Something else owns it. Remap the host side in `docker-compose.yml` and update your `.env`. |
