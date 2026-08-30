import { createZodDto } from 'nestjs-zod';
import { z } from 'zod';

/**
 * Shape of the `orders` row returned by the insert. `amount` comes back from
 * the postgres numeric column as a string, and `createdAt` is serialised to an
 * ISO-8601 timestamp over HTTP.
 */
const orderResponseSchema = z.object({
  id: z.uuid().meta({
    description:
      'Order id. Also the outbox row `aggregateid`, which becomes the Kafka message key.',
    example: '3f1c9d5e-0d2a-4d5c-9a6e-7f8b1c2d3e4f',
  }),
  customerEmail: z.email().meta({ example: 'ada@example.com' }),
  sku: z.string().meta({ example: 'WIDGET-1' }),
  quantity: z.int().meta({ example: 2 }),
  amount: z.string().meta({
    description: 'Order total as returned by postgres numeric.',
    example: '39.98',
  }),
  createdAt: z.iso.datetime().meta({ example: '2026-08-30T12:34:56.000Z' }),
});

export class OrderResponseDto extends createZodDto(orderResponseSchema) {}
