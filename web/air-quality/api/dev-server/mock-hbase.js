// A stand-in for the HBase REST server, for working on the app without the cluster.
// Serves one real row (Cook County, June 2023) in REST's JSON format: as a single row, and in prefix scans
// (GET /<table>/<prefix>*, HBase REST's stateless scan). Everything else is 404.

import { createServer } from 'node:http';

import { COOK_JUNE_KEY, COUNTY_MONTH_TABLE, cookJuneRestJson } from '../core/test/fixtures.js';

const port = Number(process.env.PORT ?? 8070);
const TABLE = COUNTY_MONTH_TABLE;
const rows = { [COOK_JUNE_KEY]: cookJuneRestJson().Row[0] };

const sendJson = (res, value) => {
  res.writeHead(200, { 'content-type': 'application/json' });
  res.end(JSON.stringify(value));
};

createServer((req, res) => {
  const url = new URL(req.url, 'http://mock');
  const [, table, spec] = url.pathname.split('/').map(decodeURIComponent);
  if (req.method === 'GET' && table === TABLE && spec?.endsWith('*')) {
    const q = url.searchParams;
    const prefix = spec.slice(0, -1);
    const start = q.get('startrow') ?? prefix;
    const inclusive = q.get('includeStartRow') !== 'false';
    const keys = Object.keys(rows)
      .sort()
      .filter((k) => k.startsWith(prefix) && (inclusive ? k >= start : k > start))
      .slice(0, Number(q.get('limit') ?? Infinity));
    return sendJson(res, { Row: keys.map((k) => rows[k]) });
  }
  if (req.method === 'GET' && table === TABLE && rows[spec]) return sendJson(res, { Row: [rows[spec]] });
  res.writeHead(404, { 'content-type': 'text/plain' });
  res.end('Not found\n');
}).listen(port, () => console.log(`mock HBase REST on http://localhost:${port} (only row: ${COOK_JUNE_KEY} in ${TABLE})`));