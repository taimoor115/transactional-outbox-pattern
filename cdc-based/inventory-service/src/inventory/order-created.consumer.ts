import {
  Inject,
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import { Consumer, Kafka } from 'kafkajs';
import { Database, DRIZZLE } from '../db/db.module';
import { processedEvents } from '../db/schema';
import { KAFKA_CLIENT } from '../kafka/kafka.module';
import { InventoryService } from './inventory.service';

/**
 * Topic name is decided by Debezium, not by us:
 *   route.topic.replacement = "outbox.event.${routedByValue}"
 *   routedByValue           = the outbox row's `aggregatetype` column = 'order'
 */
const TOPIC = 'outbox.event.order';

/**
 * Kafka consumer group. Kafka tracks a committed offset per (group, partition),
 * so this is what makes restarts resume instead of replaying everything.
 * Two instances of this service with the same groupId share the partitions.
 */
const GROUP_ID = 'inventory-service';

/** Identifies us in the processed_events ledger. */
const CONSUMER_NAME = 'inventory-order-created';

interface OrderCreatedPayload {
  orderId: string;
  customerEmail: string;
  sku: string;
  quantity: number;
  amount: string;
}

@Injectable()
export class OrderCreatedConsumer implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(OrderCreatedConsumer.name);
  private consumer: Consumer;

  constructor(
    @Inject(KAFKA_CLIENT) private readonly kafka: Kafka,
    @Inject(DRIZZLE) private readonly db: Database,
    private readonly inventoryService: InventoryService,
  ) {}

  async onModuleInit() {
    await this.ensureTopicExists();

    this.consumer = this.kafka.consumer({ groupId: GROUP_ID });
    await this.consumer.connect();

    // fromBeginning only applies the FIRST time this group is seen. After that
    // Kafka has a committed offset and resumes from there.
    await this.consumer.subscribe({ topic: TOPIC, fromBeginning: true });

    await this.consumer.run({
      eachMessage: async ({ message, partition }) => {
        // The Outbox Event Router puts the outbox row's uuid in the `id`
        // header. We can de-duplicate WITHOUT parsing the payload.
        const eventId = message.headers?.id?.toString();
        const eventType = message.headers?.eventType?.toString();
        const key = message.key?.toString();

        this.logger.log(
          `<- ${TOPIC}[${partition}] offset=${message.offset} key=${key} eventType=${eventType} id=${eventId}`,
        );

        if (!eventId) {
          // Nothing to de-duplicate on. Log and move on rather than looping
          // forever on a malformed message.
          this.logger.error('Message has no `id` header — skipping.');
          return;
        }

        await this.handle(eventId, message.value);
      },
    });

    this.logger.log(`Subscribed to ${TOPIC} as group "${GROUP_ID}"`);
  }

  /**
   * Create the topic if it does not exist yet.
   *
   * Why this is needed: the topic is normally created by Debezium when it
   * publishes the FIRST message. But this service usually starts before any
   * order has been placed — and kafkajs throws UNKNOWN_TOPIC_OR_PARTITION and
   * kills the process if you subscribe to a topic that does not exist.
   *
   * `createTopics` is idempotent: it returns false if the topic is already
   * there. `waitForLeaders` blocks until a partition leader is elected, so the
   * subscribe below cannot race it.
   *
   * A production system would create topics deliberately (Terraform, a CLI
   * step) rather than letting services do it, but for a demo this removes a
   * confusing startup ordering trap.
   */
  private async ensureTopicExists() {
    const admin = this.kafka.admin();
    try {
      await admin.connect();
      const created = await admin.createTopics({
        topics: [{ topic: TOPIC, numPartitions: 1, replicationFactor: 1 }],
        waitForLeaders: true,
      });
      if (created) {
        this.logger.log(
          `Topic ${TOPIC} did not exist yet — created it so we can subscribe before the first order.`,
        );
      }
    } finally {
      await admin.disconnect();
    }
  }

  /**
   * One transaction: claim the event, then act on it.
   *
   * If the claim insert returns 0 rows we have already handled this event, so
   * we return without touching stock. If anything below throws, the whole
   * transaction rolls back — including the ledger row — so the redelivery is a
   * genuine retry rather than a skipped duplicate.
   */
  private async handle(eventId: string, value: Buffer | null) {
    const payload = JSON.parse(
      (value ?? Buffer.from('{}')).toString(),
    ) as OrderCreatedPayload;

    await this.db.transaction(async (tx) => {
      const claimed = await tx
        .insert(processedEvents)
        .values({ eventId, consumer: CONSUMER_NAME })
        .onConflictDoNothing()
        .returning();

      if (claimed.length === 0) {
        this.logger.warn(
          `Duplicate delivery of event ${eventId} — already processed, skipping.`,
        );
        return;
      }

      await this.inventoryService.reserve(tx, payload.sku, payload.quantity);
    });
  }

  /**
   * Graceful shutdown. Without this, kafkajs keeps the group membership alive
   * until the session times out and the next start rebalances slowly.
   */
  async onModuleDestroy() {
    await this.consumer?.disconnect();
  }
}
