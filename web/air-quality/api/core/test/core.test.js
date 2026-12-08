import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';

import { decodeValue } from '../handlers.js';
import { createHBaseClient, HBaseError } from '../hbase.js';
import { COOK_JUNE_KEY, COUNTY_MONTH_TABLE, cookJuneCells, cookJuneRestJson } from './fixtures.js';

const COUNTY_HOUR_TABLE = 'harshinij_aq_county_hour';

// A throwaway HTTP server standing in for HBase REST. `handle(req, res, info)` answers each request;
// info.requestOnSocket counts requests on the current connection (1 = new connection).
async function fakeHBase(handle) {
  let connections = 0;
  const server = createServer((req, res) => {
    req.socket.requests = (req.socket.requests ?? 0) + 1;
    let body = '';
    req.on('data', (chunk) => (body += chunk));
    req.on('end', () => handle(req, res, { body, requestOnSocket: req.socket.requests }));
  });
  server.on('connection', () => (connections += 1));
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    url: `http://127.0.0.1:${server.address().port}`,
    connections: () => connections,
    close: () => {
      server.closeAllConnections();
      return new Promise((resolve) => server.close(resolve));
    },
  };
}

const sendJson = (res, status, value) => {
  res.writeHead(status, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(value));
};

test('the real Cook County June 2023 row decodes to its counts', () => {
  const cells = cookJuneCells();
  const value = (column) => decodeValue(cells[column]);
  assert.equal(value('aqi:days'), 30);
  assert.equal(value('aqi:aqi_total'), 3261);
  assert.equal((value('aqi:aqi_total') / value('aqi:days')).toFixed(1), '108.7');
  // The days in each category add up to the days reported.
  const categories = ['good', 'moderate', 'usg', 'unhealthy', 'very_unhealthy', 'hazardous'];
  assert.equal(categories.reduce((sum, c) => sum + value(`aqi:${c}_days`), 0), 30);
  assert.equal(value('aqi:usg_days'), 13);
  assert.equal(value('aqi:hazardous_days'), 0);
});

test('hbase.getRow decodes REST JSON, maps 404 to null, and times the request', async () => {
  const paths = [];
  const server = await fakeHBase((req, res) => {
    paths.push(req.url);
    if (req.url === `/${COUNTY_MONTH_TABLE}/${COOK_JUNE_KEY}`) setTimeout(() => sendJson(res, 200, cookJuneRestJson()), 30);
    else sendJson(res, 404, {});
  });
  const hbase = createHBaseClient({ baseUrl: server.url });
  try {
    const found = await hbase.getRow(COUNTY_MONTH_TABLE, COOK_JUNE_KEY);
    assert.equal(decodeValue(found.cells['aqi:days']), 30);
    assert.ok(found.ms >= 25 && found.ms < 1000, `ms was ${found.ms}`);
    const missing = await hbase.getRow(COUNTY_MONTH_TABLE, '17031209912');
    assert.equal(missing.cells, null);
    assert.deepEqual(paths, [`/${COUNTY_MONTH_TABLE}/${COOK_JUNE_KEY}`, `/${COUNTY_MONTH_TABLE}/17031209912`]);
  } finally {
    hbase.close();
    await server.close();
  }
});

test('hbase client keeps the connection open between requests', async () => {
  const server = await fakeHBase((req, res) => sendJson(res, 200, cookJuneRestJson()));
  const hbase = createHBaseClient({ baseUrl: server.url });
  try {
    for (let i = 0; i < 3; i += 1) await hbase.getRow(COUNTY_MONTH_TABLE, COOK_JUNE_KEY);
    assert.equal(server.connections(), 1);
  } finally {
    hbase.close();
    await server.close();
  }
});

test('hbase client retries a read once if a kept-alive connection was dropped', async () => {
  // The server drops the connection on its second request, as if it had closed it while idle.
  const server = await fakeHBase((req, res, { requestOnSocket }) => {
    if (requestOnSocket === 2) req.socket.destroy();
    else sendJson(res, 200, cookJuneRestJson());
  });
  const hbase = createHBaseClient({ baseUrl: server.url });
  try {
    await hbase.getRow(COUNTY_MONTH_TABLE, COOK_JUNE_KEY);
    const again = await hbase.getRow(COUNTY_MONTH_TABLE, COOK_JUNE_KEY);
    assert.equal(decodeValue(again.cells['aqi:days']), 30);
    assert.equal(server.connections(), 2);
  } finally {
    hbase.close();
    await server.close();
  }
});

test('hbase client reports an unreachable server as HBaseError', async () => {
  const hbase = createHBaseClient({ baseUrl: 'http://127.0.0.1:1' });
  try {
    await assert.rejects(hbase.getRow(COUNTY_MONTH_TABLE, COOK_JUNE_KEY), HBaseError);
  } finally {
    hbase.close();
  }
});

test('hbase client refuses tables outside the allowlist and non-http URLs', async () => {
  const hbase = createHBaseClient({ baseUrl: 'http://127.0.0.1:1' });
  try {
    await assert.rejects(hbase.getRow('hbase:meta', 'x'), HBaseError);
    await assert.rejects(hbase.scanPrefix('hbase:meta', '17031'), HBaseError);
  } finally {
    hbase.close();
  }
  assert.throws(() => createHBaseClient({ baseUrl: 'https://hbase:8070' }), HBaseError);
});

// Stands in for HBase REST's stateless scan, GET /<table>/<prefix>*?..., over `keys`:
// the prefix filter, startrow (inclusive unless includeStartRow=false), endrow (exclusive), and
// limit (in rows), as in HBase 2.6's TableResource.getScanResource.
function fakeStatelessScan(keys, requests) {
  return (req, res) => {
    const url = new URL(req.url, 'http://hbase');
    requests.push({ method: req.method, path: url.pathname, query: Object.fromEntries(url.searchParams) });
    const prefix = decodeURIComponent(url.pathname.split('/')[2]).replace(/\*$/, '');
    const q = url.searchParams;
    const start = q.get('startrow') ?? prefix;
    const inclusive = q.get('includeStartRow') !== 'false';
    const rows = [...keys]
      .sort()
      .filter((k) => k.startsWith(prefix))
      .filter((k) => (inclusive ? k >= start : k > start))
      .filter((k) => !q.get('endrow') || k < q.get('endrow'))
      .slice(0, Number(q.get('limit') ?? Infinity))
      .map((k) => ({
        key: Buffer.from(k).toString('base64'),
        Cell: [{ column: Buffer.from('aqi:days').toString('base64'), $: Buffer.from(k).toString('base64') }],
      }));
    sendJson(res, 200, { Row: rows });
  };
}

test('hbase.scanPrefix pages through a prefix with a key cursor, with no gaps or repeats', async () => {
  // Seven months of Cook County (17031), plus neighbors that the prefix must leave out.
  const cook = ['17031202301', '17031202302', '17031202303', '17031202304', '17031202305', '17031202306', '17031202307'];
  const requests = [];
  const server = await fakeHBase(fakeStatelessScan(['06051202301', '17030202301', '17043202301', ...cook], requests));
  const hbase = createHBaseClient({ baseUrl: server.url });
  try {
    const pages = [];
    let after = null;
    do {
      const page = await hbase.scanPrefix(COUNTY_MONTH_TABLE, '17031', { pageSize: 3, after });
      pages.push(page.rows.map((r) => r.key));
      after = page.next;
    } while (after !== null);

    assert.deepEqual(pages, [cook.slice(0, 3), cook.slice(3, 6), cook.slice(6)]);
    // Stateless: plain GETs, each asking for one row past the page, resuming after the cursor.
    assert.ok(requests.every((r) => r.method === 'GET' && r.path === `/${COUNTY_MONTH_TABLE}/17031*`));
    assert.deepEqual(requests.map((r) => r.query.limit), ['4', '4', '4']);
    assert.equal(requests[0].query.startrow, undefined);
    assert.deepEqual(requests.slice(1).map((r) => [r.query.startrow, r.query.includeStartRow]), [
      ['17031202303', 'false'],
      ['17031202306', 'false'],
    ]);
    assert.ok(requests.every((r) => r.query.endrow === '17032'));
  } finally {
    hbase.close();
    await server.close();
  }
});

test('hbase.scanPrefix ends on a full last page, and decodes cells', async () => {
  const server = await fakeHBase(fakeStatelessScan(['17031PM2502', '17031PM2500', '17031PM2501'], []));
  const hbase = createHBaseClient({ baseUrl: server.url });
  try {
    const page = await hbase.scanPrefix(COUNTY_HOUR_TABLE, '17031PM25', { pageSize: 3 });
    assert.deepEqual(page.rows.map((r) => r.key), ['17031PM2500', '17031PM2501', '17031PM2502']);
    assert.equal(page.next, null);
    assert.equal(page.rows[0].cells['aqi:days'].toString(), '17031PM2500');

    const none = await hbase.scanPrefix(COUNTY_HOUR_TABLE, '99999', { pageSize: 3 });
    assert.deepEqual(none, { rows: [], next: null });
  } finally {
    hbase.close();
    await server.close();
  }
});

test('hbase.scanPrefix rejects bad prefixes, page sizes, and cursors without calling HBase', async () => {
  const requests = [];
  const server = await fakeHBase(fakeStatelessScan([], requests));
  const hbase = createHBaseClient({ baseUrl: server.url });
  const scan = (prefix, options) => hbase.scanPrefix(COUNTY_MONTH_TABLE, prefix, options);
  try {
    await assert.rejects(scan('17031*', { pageSize: 3 }), HBaseError);
    await assert.rejects(scan('17031', {}), HBaseError);
    await assert.rejects(scan('17031', { pageSize: 0 }), HBaseError);
    await assert.rejects(scan('17031', { pageSize: 2.5 }), HBaseError);
    // A cursor from another prefix can't move the scan outside this one.
    await assert.rejects(scan('17031', { pageSize: 3, after: '06051202301' }), HBaseError);
    assert.equal(requests.length, 0);
  } finally {
    hbase.close();
    await server.close();
  }
});