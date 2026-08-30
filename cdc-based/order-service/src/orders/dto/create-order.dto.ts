import { createZodDto } from 'nestjs-zod';
import { z } from 'zod';

const createOrderSchema = z.object({
  customerEmail: z.email().meta({
    description: 'Email of the customer placing the order.',
    example: 'ada@example.com',
  }),
  sku: z.string().min(1).meta({
    description: 'Seeded SKUs in inventory-service: WIDGET-1, GADGET-2, GIZMO-3.',
    example: 'WIDGET-1',
  }),
  quantity: z.int().positive().max(100).meta({
    description: 'How many units the inventory service should reserve.',
    example: 2,
  }),
});

export class CreateOrderDto extends createZodDto(createOrderSchema) {}
