import { NestFactory } from '@nestjs/core';
import { DocumentBuilder, SwaggerModule } from '@nestjs/swagger';
import { cleanupOpenApiDoc } from 'nestjs-zod';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  // Required for OnModuleDestroy to fire, which disconnects the Kafka consumer.
  app.enableShutdownHooks();

  const config = new DocumentBuilder()
    .setTitle('CDC Outbox — Inventory Service')
    .setDescription(
      'Consumes the Kafka topic `outbox.event.order` published by Debezium ' +
        'from order-service\'s outbox table, and reserves stock. Delivery is ' +
        'at-least-once, so every event is claimed in `processed_events` first.',
    )
    .setVersion('1.0')
    .addTag('inventory')
    .build();

  const document = SwaggerModule.createDocument(app, config);
  SwaggerModule.setup('api', app, cleanupOpenApiDoc(document), {
    swaggerOptions: { persistAuthorization: true },
  });

  const port = process.env.PORT ?? 3001;
  await app.listen(port);
  console.log(
    `inventory-service listening. Swagger UI: http://localhost:${port}/api`,
  );
}
void bootstrap();
