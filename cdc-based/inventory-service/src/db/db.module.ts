import { Global, Module } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { drizzle } from 'drizzle-orm/postgres-js';
import postgres from 'postgres';
import * as schema from './schema';

/** DI token. Inject with `@Inject(DRIZZLE) private readonly db: Database`. */
export const DRIZZLE = Symbol('DRIZZLE');

export type Database = ReturnType<typeof createDb>;

/**
 * The `tx` object handed to `db.transaction(async (tx) => ...)`. It exposes the
 * same query builder as `Database`, but every statement runs inside the open
 * transaction. Services take this so the caller decides the boundary.
 */
export type DbTransaction = Parameters<
  Parameters<Database['transaction']>[0]
>[0];

function createDb(url: string) {
  const client = postgres(url);
  return drizzle(client, { schema });
}

@Global()
@Module({
  providers: [
    {
      provide: DRIZZLE,
      useFactory: (config: ConfigService) =>
        createDb(config.getOrThrow<string>('DATABASE_URL')),
      inject: [ConfigService],
    },
  ],
  exports: [DRIZZLE],
})
export class DbModule {}
