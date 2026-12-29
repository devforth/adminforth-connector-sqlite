import test from 'node:test';
import assert from 'node:assert/strict';
import { runFilterContract } from 'adminforth';
import SQLiteConnector from '../dist/index.js';

test('strictFilters', async () => {
  const connector = new SQLiteConnector();
  await connector.setupClient('sqlite://:memory:');
  connector.client.exec(`CREATE TABLE filter_contract (
    id INTEGER PRIMARY KEY, name VARCHAR(255), note TEXT, qty INTEGER, price REAL,
    active BOOLEAN, created_at TIMESTAMP, tags JSON, nums JSON
  )`);
  assert.deepEqual(await runFilterContract(connector), []);
});
