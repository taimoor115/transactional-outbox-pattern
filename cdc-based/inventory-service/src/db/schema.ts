import {
  integer,
  pgTable,
  primaryKey,
  text,
  timestamp,
  uuid,
} from 'drizzle-orm/pg-core';

/**
 * Stock levels. `available` is what can still be sold; `reserved` is what an
 * order has claimed but not yet shipped.
 */
export const inventory = pgTable('inventory', {
  sku: text('sku').primaryKey(),
  available: integer('available').notNull().default(0),
  reserved: integer('reserved').notNull().default(0),
  updatedAt: timestamp('updated_at').notNull().defaultNow(),
});

/**
 * The idempotency ledger — the consumer-side half of the outbox pattern.
 *
 * CDC does NOT give you exactly-once delivery. If Kafka Connect restarts, or
 * this consumer crashes after handling a message but before committing its
 * offset, the same event arrives again. Inserting the event id here with
 * ON CONFLICT DO NOTHING inside the same transaction as the stock update makes
 * reprocessing a no-op.
 *
 * The event id is the outbox row's uuid, delivered as the Kafka header `id`.
 *
 * The composite primary key means several different consumers can each process
 * the same event once.
 */
export const processedEvents = pgTable(
  'processed_events',
  {
    eventId: uuid('event_id').notNull(),
    consumer: text('consumer').notNull(),
    processedAt: timestamp('processed_at').notNull().defaultNow(),
  },
  (t) => [primaryKey({ columns: [t.eventId, t.consumer] })],
);

export type InventoryItem = typeof inventory.$inferSelect;
