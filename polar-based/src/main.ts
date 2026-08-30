import { NestFactory } from '@nestjs/core';
import { DocumentBuilder, SwaggerModule } from '@nestjs/swagger';
import { cleanupOpenApiDoc } from 'nestjs-zod';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);

  const config = new DocumentBuilder()
    .setTitle('NestJS Outbox')
    .setDescription(
      'Transactional outbox demo. `POST /orders` writes the order and its ' +
        '`order.created` outbox row in one transaction; the outbox publisher ' +
        'polls every OUTBOX_POLL_INTERVAL_MS and drains pending rows to Pulsar.',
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
  console.log(`Swagger UI: http://localhost:${port}/api`);
}
bootstrap();
