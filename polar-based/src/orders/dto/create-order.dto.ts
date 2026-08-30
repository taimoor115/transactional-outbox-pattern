import { createZodDto } from 'nestjs-zod';
import { z } from 'zod';

const createOrderSchema = z.object({
  customerEmail: z.email().meta({
    description: 'Email of the customer placing the order.',
    example: 'ada@example.com',
  }),
  amount: z.number().positive().meta({
    description: 'Order total. Persisted with 2 decimal places.',
    example: 49.99,
  }),
});

export class CreateOrderDto extends createZodDto(createOrderSchema) {}
