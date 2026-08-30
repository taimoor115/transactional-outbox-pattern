import { Inject, Injectable, Logger, NotFoundException } from '@nestjs/common';
import { eq } from 'drizzle-orm';
import { Database, DRIZZLE } from '../db/db.module';
import { orders, outbox } from '../db/schema';
import { CreateOrderDto } from './dto/create-order.dto';

/** Unit price per item. Hard-coded to keep the demo about CDC, not pricing. */
const UNIT_PRICE = 19.99;

@Injectable()
export class OrdersService {
  private readonly logger = new Logger(OrdersService.name);

  constructor(@Inject(DRIZZLE) private readonly db: Database) {}

  /**
   * THE WHOLE PATTERN LIVES HERE.
   *
   * Two INSERTs, one transaction. Either both rows exist or neither does.
   * There is no broker client in this file — there is no broker client in this
   * entire service. Look at package.json: no kafkajs, no pulsar-client.
   *
   * Once this transaction commits, the event is guaranteed to be delivered,
   * because the commit is what writes it into the Postgres write-ahead log,
   * and Debezium is tailing that log.
   */
  async create(dto: CreateOrderDto) {
    return this.db.transaction(async (tx) => {
      const [order] = await tx
        .insert(orders)
        .values({
          customerEmail: dto.customerEmail,
          sku: dto.sku,
          quantity: dto.quantity,
          amount: (dto.quantity * UNIT_PRICE).toFixed(2),
        })
        .returning();

      await tx.insert(outbox).values({
        // 'order' decides the Kafka topic: outbox.event.order
        aggregatetype: 'order',
        // becomes the Kafka message key -> per-order ordering
        aggregateid: order.id,
        // becomes the Kafka header `eventType`
        type: 'OrderCreated',
        // becomes the Kafka message value, exactly as written here
        payload: {
          orderId: order.id,
          customerEmail: order.customerEmail,
          sku: order.sku,
          quantity: order.quantity,
          amount: order.amount,
        },
      });

      this.logger.log(
        `Committed order ${order.id} + outbox row. Debezium takes it from here.`,
      );

      return order;
    });
  }

  async findOne(id: string) {
    const [order] = await this.db
      .select()
      .from(orders)
      .where(eq(orders.id, id))
      .limit(1);

    if (!order) throw new NotFoundException(`Order ${id} not found`);
    return order;
  }
}
