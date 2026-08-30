import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { APP_PIPE } from '@nestjs/core';
import { ZodValidationPipe } from 'nestjs-zod';
import { DbModule } from './db/db.module';
import { OrdersModule } from './orders/orders.module';

/**
 * Compare this with ../../polar-based/src/app.module.ts.
 *
 * Missing here: ScheduleModule (no poller), PulsarModule (no broker client),
 * OutboxModule (no relay), ConsumersModule (that lives in inventory-service).
 *
 * A CDC-based producer is just a normal CRUD app.
 */
@Module({
  imports: [ConfigModule.forRoot({ isGlobal: true }), DbModule, OrdersModule],
  providers: [
    {
      provide: APP_PIPE,
      useClass: ZodValidationPipe,
    },
  ],
})
export class AppModule {}
