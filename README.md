# nestjs-outbox

Two runnable NestJS implementations of the **transactional outbox pattern**,
built to be read side by side. They solve the identical problem — never lose an
event, never publish one for a transaction that rolled back — and differ only in
**who moves the outbox row to the broker**.

| | [`polar-based/`](polar-based/README.md) | [`cdc-based/`](cdc-based/README.md) |
|---|---|---|
| Relay | A poller **you write** (`@Interval` + `FOR UPDATE SKIP LOCKED`) | **Debezium** tailing the Postgres WAL |
| Broker | Apache Pulsar | Apache Kafka (+ Kafka Connect) |
| Latency | one poll interval (5s default) | milliseconds |
| Producer code | poller, broker client, retry, status columns | none — the service has no broker dependency |
| Outbox table | `status`, `available_at`, `published_at`, `last_error` | insert-only, five Debezium-shaped columns |
| Shape | one app | two apps: `order-service` + `inventory-service` |
| Extra ops burden | none beyond the broker | Kafka Connect + a Postgres replication slot |
| Delivery | at-least-once | at-least-once (**still** — CDC is not exactly-once) |

Both use PostgreSQL with Drizzle ORM, zod DTOs via `nestjs-zod`, Swagger, and
pnpm. Both consumers de-duplicate through a `processed_events` ledger.

Each folder has its own README with setup commands, an end-to-end walkthrough,
design notes and a troubleshooting table. Ports do not overlap, so you can run
both stacks at once.

**Start with [`polar-based/`](polar-based/README.md)** if you want to see the
pattern with no infrastructure magic, then read
[`cdc-based/`](cdc-based/README.md) to see how much of it Debezium deletes.
