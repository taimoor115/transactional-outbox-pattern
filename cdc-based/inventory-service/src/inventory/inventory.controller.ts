import { Controller, Get } from '@nestjs/common';
import { ApiOkResponse, ApiOperation, ApiTags } from '@nestjs/swagger';
import { InventoryService } from './inventory.service';

@ApiTags('inventory')
@Controller('inventory')
export class InventoryController {
  constructor(private readonly inventoryService: InventoryService) {}

  @Get()
  @ApiOperation({
    summary: 'Current stock levels',
    description:
      'Call this before and after POSTing an order to order-service (:3000) ' +
      'to watch the CDC pipeline land: `available` goes down, `reserved` goes up.',
  })
  @ApiOkResponse({
    schema: {
      type: 'array',
      items: {
        type: 'object',
        properties: {
          sku: { type: 'string', example: 'WIDGET-1' },
          available: { type: 'integer', example: 98 },
          reserved: { type: 'integer', example: 2 },
          updatedAt: { type: 'string', format: 'date-time' },
        },
      },
    },
  })
  findAll() {
    return this.inventoryService.findAll();
  }
}
