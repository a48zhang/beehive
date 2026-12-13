import { readFileSync } from 'node:fs';
import { DatabaseSync } from 'node:sqlite';
import { timingSafeEqual } from 'node:crypto';

export const schema = readFileSync(new URL('../migrations/0001_initial.sql', import.meta.url), 'utf8');

export function bindings(databasePath = ':memory:') {
  const database = new DatabaseSync(databasePath);
  database.exec(schema);
  // Workers extends SubtleCrypto with timingSafeEqual.
  Object.defineProperty(crypto.subtle, 'timingSafeEqual', {
    configurable: true,
    value: (a, b) => timingSafeEqual(new Uint8Array(a), new Uint8Array(b)),
  });

  const db = {
    prepare(query) {
      const statement = database.prepare(query);
      return {
        bind(...params) {
          return {
            first() {
              return statement.get(...params) ?? null;
            },
            all() {
              return statement.columns().length
                ? { results: statement.all(...params) }
                : { results: [], meta: statement.run(...params) };
            },
          };
        },
      };
    },
    batch(statements) {
      database.exec('BEGIN IMMEDIATE');
      try {
        const results = statements.map((statement) => statement.all());
        database.exec('COMMIT');
        return results;
      } catch (error) {
        database.exec('ROLLBACK');
        throw error;
      }
    },
  };

  const blobs = new Map();
  return {
    BEEHIVE_CLOUD_TOKEN: 'test-token',
    DB: db,
    BLOBS: {
      async put(key, bytes) {
        blobs.set(key, bytes);
      },
      async get(key) {
        const body = blobs.get(key);
        return body ? { body, size: body.byteLength } : null;
      },
    },
  };
}
