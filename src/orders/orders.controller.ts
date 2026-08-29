import { Body, Controller, Post } from '@nestjs/common';
import {
  ApiBadRequestResponse,
  ApiCreatedResponse,
  ApiOperation,
  ApiTags,
} from '@nestjs/swagger';
import { CreateOrderDto } from './dto/create-order.dto';
import { OrderResponseDto } from './dto/order-response.dto';
import { OrdersService } from './orders.service';

@ApiTags('orders')
@Controller('orders')
export class OrdersController {
  constructor(private readonly ordersService: OrdersService) {}

  @Post()
  @ApiOperation({
    summary: 'Create an order and enqueue its order.created event',
    description:
      'Inserts the order row and a `pending` outbox row in a single ' +
      'transaction. The event is published to Pulsar asynchronously by the ' +
      'outbox poller, so a 201 here means the event is durably queued, not ' +
      'yet delivered.',
  })
  @ApiCreatedResponse({ type: OrderResponseDto })
  @ApiBadRequestResponse({ description: 'Zod validation failed on the body.' })
  create(@Body() dto: CreateOrderDto) {
    return this.ordersService.create(dto);
  }
}
