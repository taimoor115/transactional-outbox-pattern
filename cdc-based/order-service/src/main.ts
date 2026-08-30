import { NestFactory } from '@nestjs/core';
import { DocumentBuilder, SwaggerModule } from '@nestjs/swagger';
import { cleanupOpenApiDoc } from 'nestjs-zod';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  app.enableShutdownHooks();

  const config = new DocumentBuilder()
    .setTitle('CDC Outbox — Order Service')
    .setDescription(
      'CDC-based transactional outbox. `POST /orders` writes the order and its ' +
        'outbox row in one transaction and stops there. Debezium tails the ' +
        'Postgres WAL and publishes the outbox INSERT to the Kafka topic ' +
        '`outbox.event.order`, where inventory-service consumes it.',
    )
    .setVersion('1.0')
    .addTag('orders')
    .build();

  const document = SwaggerModule.createDocument(app, config);
  SwaggerModule.setup('api', app, cleanupOpenApiDoc(document), {
    swaggerOptions: { persistAuthorization: true },
  });

  const port = process.env.PORT ?? 3000;
  await app.listen(port);
  console.log(`order-service listening. Swagger UI: http://localhost:${port}/api`);
}
void bootstrap();
