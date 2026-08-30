import { Global, Module } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Kafka, logLevel } from 'kafkajs';

/**
 * DI token for the raw kafkajs client.
 *
 * This mirrors ../../polar-based/src/pulsar/pulsar.module.ts one-for-one — the
 * broker is a @Global provider behind a Symbol, so swapping Pulsar for Kafka is
 * conceptually a one-file change.
 */
export const KAFKA_CLIENT = Symbol('KAFKA_CLIENT');

@Global()
@Module({
  providers: [
    {
      provide: KAFKA_CLIENT,
      useFactory: (config: ConfigService) =>
        new Kafka({
          clientId: 'inventory-service',
          // comma-separated so you can point at a real multi-broker cluster
          brokers: config
            .getOrThrow<string>('KAFKA_BROKERS')
            .split(',')
            .map((b) => b.trim()),
          logLevel: logLevel.WARN,
        }),
      inject: [ConfigService],
    },
  ],
  exports: [KAFKA_CLIENT],
})
export class KafkaModule {}
