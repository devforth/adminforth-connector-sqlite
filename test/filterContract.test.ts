import test from 'node:test';
import assert from 'node:assert/strict';
import { buildFilterContractResource, filterContractRows, runFilterContract, Filters } from 'adminforth';
import SQLiteConnector from '../dist/index.js';

// the connector declares every capability the kit uses
const expectedSkipped: string[] = [];

// DATETIME storages: TIMESTAMP holds unix seconds, DATETIME the ISO string as given, VARCHAR a normalized ISO string
for (const createdAtType of ['TIMESTAMP', 'DATETIME', 'VARCHAR(30)']) {
  test(`created_at ${createdAtType}`, async (t) => {
    const connector = new SQLiteConnector();
    await connector.setupClient('sqlite://:memory:');
    t.after(() => connector.close());
    connector.client.exec(`CREATE TABLE filter_contract (
      id INTEGER PRIMARY KEY, name VARCHAR(255), note TEXT, qty INTEGER, price REAL,
      active BOOLEAN, created_at ${createdAtType}, tags JSON, nums JSON
    )`);
    const resource = await buildFilterContractResource(connector);
    for (const record of filterContractRows) {
      await connector.createRecord({ resource, record, adminUser: null });
    }

    await t.test('filter contract', async () => {
      const results = await runFilterContract({ connector, resource });

      assert.deepEqual(results.filter((result) => 'ok' in result && !result.ok), []);
      assert.deepEqual(results.filter((result) => 'skipped' in result).map((result) => result.name), expectedSkipped);
    });

    await t.test('aggregate with filters', async () => {
      const filters = connector.validateAndNormalizeInputFilters(Filters.IN('tags', ['red']));
      const aggregations = { qty: { operation: 'sum', field: 'qty' } };

      assert.deepEqual(await connector.aggregate({ resource, filters, aggregations }), [{ qty: 10 }]);
      assert.deepEqual(
        await connector.aggregate({ resource, filters, aggregations, groupBy: { type: 'date_trunc', field: 'created_at', truncation: 'month' } }),
        [{ group: '2024-01-01', qty: 10 }],
      );
    });

    await t.test('create, read, update, delete', async () => {
      const record = { id: 10, name: 'Kappa', note: null, qty: 1, price: 1.5, active: true, created_at: '2024-05-05T05:05:05.000Z', tags: ['a'], nums: [7] };

      const { ok, createdRecord } = await connector.createRecord({ resource, record, adminUser: null });
      assert.equal(ok, true);
      assert.deepEqual(createdRecord, record);

      await connector.updateRecordOriginalValues({ resource, recordId: '10', newValues: { name: 'Lambda' } });
      assert.deepEqual(await connector.getRecordByPrimaryKey(resource, '10'), { ...record, name: 'Lambda' });

      assert.equal(await connector.deleteRecord({ resource, recordId: '10' }), true);
      assert.equal(await connector.getRecordByPrimaryKey(resource, '10'), null);
    });

    await t.test('array in/nin with invalid JSON rows', async () => {
      connector.client.exec(`INSERT INTO filter_contract (id, tags) VALUES (20, ''), (21, 'abc')`);
      const query = async (filter) => {
        const filters = connector.validateAndNormalizeInputFilters(filter);
        const { data, total } = await connector.getData({ resource, limit: 100, offset: 0, sort: [], filters, getTotals: true });
        return { ids: data.map((row) => row.id).sort((a, b) => a - b), total };
      };

      assert.deepEqual(await query(Filters.IN('tags', ['red'])), { ids: [1, 6], total: 2 });
      assert.deepEqual(await query(Filters.NOT_IN('tags', ['blue'])), { ids: [2, 3, 4, 6, 8, 9, 20, 21], total: 8 });
    });
  });
}
