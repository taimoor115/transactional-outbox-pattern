import { Body, Controller, Get, Param, Post } from '@nestjs/common';
import {
  ApiBadRequestResponse,
  ApiCreatedResponse,
  ApiNotFoundResponse,
  ApiOkResponse,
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
    summary: 'Create an order and write its OrderCreated outbox row',
    description:
      'Inserts the order row and an outbox row in a single transaction, then ' +
      'returns. This service never talks to Kafka. Debezium reads the outbox ' +
      'INSERT out of the Postgres write-ahead log and publishes it to the ' +
      '`outbox.event.order` topic, usually within a few hundred milliseconds.',
  })
  @ApiCreatedResponse({ type: OrderResponseDto })
  @ApiBadRequestResponse({ description: 'Zod validation failed on the body.' })
  create(@Body() dto: CreateOrderDto) {
    return this.ordersService.create(dto);
  }

  @Get(':id')
  @ApiOperation({ summary: 'Fetch one order by id' })
  @ApiOkResponse({ type: OrderResponseDto })
  @ApiNotFoundResponse({ description: 'No order with that id.' })
  findOne(@Param('id') id: string) {
    return this.ordersService.findOne(id);
  }
}
