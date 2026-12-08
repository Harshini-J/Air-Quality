import { test } from 'node:test';
import assert from 'node:assert/strict';

import { decodeValue, getTableRow, ROWS_PER_PAGE, scanTableRows } from '../handlers.js';
import { COOK_JUNE_KEY, COUNTY_MONTH_TABLE, cookJuneCells } from './fixtures.js';

const silent = { error() {} };
const TABLE = COUNTY_MONTH_TABLE;
const cursorFor = (key) => Buffer.from(key).toString('base64url');

// A stand-in for the HBase client that records how it was called.
function fakeHBase({ row = null, page = { rows: [], next: null }, fail = false } = {}) {
  const calls = [];
  return {
    calls,
    async getRow(table, key) {
      calls.push({ op: 'getRow', table, key });
      if (fail) throw new Error('down');
      return { cells: row, ms: 1 };
    },
    async scanPrefix(table, prefix, options) {
      calls.push({ op: 'scanPrefix', table, prefix, ...options });
      if (fail) throw new Error('down');
      return page;
    },
  };
}

test('decodeValue: text as a string, 8-byte counters as numbers, anything else as hex', () => {
  assert.equal(decodeValue(Buffer.from('3261')), '3261');
  assert.equal(decodeValue(Buffer.from('Cook')), 'Cook');
  assert.equal(decodeValue(Buffer.from('Illinois')), 'Illinois'); // 8 bytes, but text
  assert.equal(decodeValue(Buffer.from('0000000000000cbd', 'hex')), 3261);
  assert.equal(decodeValue(Buffer.from('ffffffffffffffff', 'hex')), -1);
  assert.equal(decodeValue(Buffer.from('7fffffffffffffff', 'hex')), '9223372036854775807'); // too big for a JS number
  assert.equal(decodeValue(Buffer.from([0xff])), '0xff');
  assert.equal(decodeValue(Buffer.from([0x00])), '0x00');
  assert.equal(decodeValue(Buffer.alloc(0)), '');
});

test('getTableRow returns the row as name:value pairs', async () => {
  const hbase = fakeHBase({ row: cookJuneCells() });
  const { status, body } = await getTableRow({ table: TABLE, key: COOK_JUNE_KEY }, { hbase });
  assert.equal(status, 200);
  assert.equal(body.key, COOK_JUNE_KEY);
  assert.equal(body.columns['aqi:days'], 30);
  assert.equal(body.columns['aqi:aqi_total'], 3261);
  assert.equal(Object.keys(body.columns).length, 8);
});

test('getTableRow: 404 for unknown tables and missing rows, 400 without a key, 502 when HBase fails', async () => {
  const hbase = fakeHBase();
  assert.equal((await getTableRow({ table: 'hbase:meta', key: 'x' }, { hbase })).status, 404);
  assert.equal((await getTableRow({ table: 'other_students_table', key: 'x' }, { hbase })).status, 404);
  assert.equal(hbase.calls.length, 0);
  assert.equal((await getTableRow({ table: TABLE, key: '' }, { hbase })).status, 400);
  assert.equal((await getTableRow({ table: TABLE, key: '17031209912' }, { hbase })).status, 404);
  assert.equal((await getTableRow({ table: TABLE, key: COOK_JUNE_KEY }, { hbase: fakeHBase({ fail: true }), log: silent })).status, 502);
});

test('scanTableRows returns a page with an opaque cursor, and continues from it', async () => {
  const page = { rows: [{ key: COOK_JUNE_KEY, cells: { 'info:county_name': Buffer.from('Cook') } }], next: COOK_JUNE_KEY };
  const hbase = fakeHBase({ page });
  const first = await scanTableRows({ table: TABLE, prefix: '17031' }, { hbase });
  assert.equal(first.status, 200);
  assert.deepEqual(first.body.rows, [{ key: COOK_JUNE_KEY, columns: { 'info:county_name': 'Cook' } }]);
  assert.equal(first.body.next, cursorFor(COOK_JUNE_KEY));
  assert.deepEqual(hbase.calls[0], { op: 'scanPrefix', table: TABLE, prefix: '17031', pageSize: ROWS_PER_PAGE, after: null });

  await scanTableRows({ table: TABLE, prefix: '17031', cursor: first.body.next }, { hbase });
  assert.equal(hbase.calls[1].after, COOK_JUNE_KEY);

  const last = await scanTableRows({ table: TABLE, prefix: '17031' }, { hbase: fakeHBase() });
  assert.deepEqual(last.body, { rows: [], next: null });
});

test('scanTableRows rejects bad prefixes and cursors without calling HBase', async () => {
  const hbase = fakeHBase();
  for (const prefix of [undefined, '', '17031*', 'a/b']) {
    assert.equal((await scanTableRows({ table: TABLE, prefix }, { hbase })).status, 400);
  }
  // A cursor from another prefix, or one that isn't ours at all.
  for (const cursor of [cursorFor('06051202301'), 'not a cursor!', '']) {
    assert.equal((await scanTableRows({ table: TABLE, prefix: '17031', cursor }, { hbase })).status, 400);
  }
  assert.equal((await scanTableRows({ table: 'nope', prefix: '17031' }, { hbase })).status, 404);
  assert.equal(hbase.calls.length, 0);
  assert.equal((await scanTableRows({ table: TABLE, prefix: '17031' }, { hbase: fakeHBase({ fail: true }), log: silent })).status, 502);
});