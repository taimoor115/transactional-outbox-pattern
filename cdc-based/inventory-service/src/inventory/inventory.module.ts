import { Module } from '@nestjs/common';
import { InventoryController } from './inventory.controller';
import { InventoryService } from './inventory.service';
import { OrderCreatedConsumer } from './order-created.consumer';

@Module({
  controllers: [InventoryController],
  providers: [InventoryService, OrderCreatedConsumer],
})
export class InventoryModule {}
