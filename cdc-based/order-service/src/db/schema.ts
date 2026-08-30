import {
  integer,
  jsonb,
  numeric,
  pgTable,
  text,
  timestamp,
  uuid,
} from 'drizzle-orm/pg-core';

/**
 * The business table. Nothing special about it.
 */
export const orders = pgTable('orders', {
  id: uuid('id').primaryKey().defaultRandom(),
  customerEmail: text('customer_email').notNull(),
  sku: text('sku').notNull(),
  quantity: integer('quantity').notNull(),
  amount: numeric('amount').notNull(),
  createdAt: timestamp('created_at').notNull().defaultNow(),
});

/**
 * The outbox table.
 *
 * These five column names are NOT arbitrary — they are the ones Debezium's
 * Outbox Event Router SMT is configured to read in
 * `cdc-based/debezium/order-outbox-connector.json`:
 *
 *   id            -> Kafka header `id`   (the event id / idempotency key)
 *   aggregatetype -> chooses the topic   ('order' => topic outbox.event.order)
 *   aggregateid   -> Kafka message KEY   (so all events for one order are
 *                                         ordered on the same partition)
 *   type          -> Kafka header `eventType`
 *   payload       -> the Kafka message VALUE, emitted verbatim
 *
 * Compare this with ../../polar-based/src/db/schema.ts. That table also has
 * `status`, `available_at`, `published_at` and `last_error`, because the
 * application itself had to track which rows it had managed to publish.
 *
 * Here NOTHING ever updates an outbox row. Debezium reads the INSERT straight
 * out of the write-ahead log, and Kafka Connect remembers its own position.
 * So there is no state machine, no retry counter, and no failure column.
 */
export const outbox = pgTable('outbox', {
  id: uuid('id').primaryKey().defaultRandom(),
  aggregatetype: text('aggregatetype').notNull(),
  aggregateid: text('aggregateid').notNull(),
  type: text('type').notNull(),
  payload: jsonb('payload').notNull(),
  createdAt: timestamp('created_at').notNull().defaultNow(),
});

export type Order = typeof orders.$inferSelect;
export type NewOutboxEvent = typeof outbox.$inferInsert;
