import { Inject, Injectable, Logger, OnModuleInit } from '@nestjs/common';
import { and, eq, gte, sql } from 'drizzle-orm';
import { Database, DbTransaction, DRIZZLE } from '../db/db.module';
import { inventory } from '../db/schema';

/** Demo stock, inserted once at boot so you have something to reserve. */
const SEED = [
  { sku: 'WIDGET-1', available: 100 },
  { sku: 'GADGET-2', available: 50 },
  { sku: 'GIZMO-3', available: 10 },
];

@Injectable()
export class InventoryService implements OnModuleInit {
  private readonly logger = new Logger(InventoryService.name);

  constructor(@Inject(DRIZZLE) private readonly db: Database) {}

  /** Idempotent seeding — safe to run on every boot. */
  async onModuleInit() {
    await this.db.insert(inventory).values(SEED).onConflictDoNothing();
  }

  findAll() {
    return this.db.select().from(inventory).orderBy(inventory.sku);
  }

  /**
   * Move `quantity` units from available to reserved.
   *
   * `tx` is passed in by the consumer so this update and the processed_events
   * insert commit together. That is what makes redelivery harmless.
   *
   * The `gte(available, quantity)` guard means an oversell simply updates zero
   * rows instead of driving stock negative.
   */
  async reserve(tx: DbTransaction, sku: string, quantity: number) {
    const updated = await tx
      .update(inventory)
      .set({
        available: sql`${inventory.available} - ${quantity}`,
        reserved: sql`${inventory.reserved} + ${quantity}`,
        updatedAt: new Date(),
      })
      .where(and(eq(inventory.sku, sku), gte(inventory.available, quantity)))
      .returning();

    if (updated.length === 0) {
      this.logger.warn(
        `Could not reserve ${quantity} x ${sku} — unknown SKU or insufficient stock.`,
      );
      return null;
    }

    this.logger.log(
      `Reserved ${quantity} x ${sku} (available now ${updated[0].available}, reserved ${updated[0].reserved})`,
    );
    return updated[0];
  }
}
