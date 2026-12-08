// Read-only HBase REST client. This is the only code that talks to HBase.
// It deliberately exposes no write, delete, schema, or raw-filter operations:
// callers can only fetch one row, or page through the rows under a validated key prefix.

import http from 'node:http';

// The only tables the API can read. To serve a new view, add its HBase table here.
export const TABLES = Object.freeze({
  harshinijAqCounties: 'harshinij_aq_counties',         // air quality: county names by code
  harshinijAqCountyMonth: 'harshinij_aq_county_month',  // air quality: AQI by county and month
  harshinijAqCountyHour: 'harshinij_aq_county_hour',    // air quality: readings by county, pollutant, hour
  harshinijAqLatest: 'harshinij_aq_latest',            // air quality: latest live reading at each site
});

const ALLOWED_TABLES = new Set(Object.values(TABLES));
const SCAN_PREFIX = /^[A-Za-z0-9_-]{1,64}$/;

export const isAllowedTable = (table) => ALLOWED_TABLES.has(table);
export const isValidScanPrefix = (prefix) => typeof prefix === 'string' && SCAN_PREFIX.test(prefix);

export class HBaseError extends Error {}

function assertTable(table) {
  if (!isAllowedTable(table)) throw new HBaseError(`Table not allowed: ${table}`);
}

// REST JSON rows look like {key, Cell: [{column, timestamp, $}]} with base64 key/column/value.
function decodeRow(row) {
  const cells = {};
  for (const cell of row.Cell ?? []) {
    cells[Buffer.from(cell.column, 'base64').toString('utf8')] = Buffer.from(cell.$, 'base64');
  }
  return { key: Buffer.from(row.key, 'base64').toString('utf8'), cells };
}

// Smallest key greater than every key starting with prefix (prefixes are ASCII, see SCAN_PREFIX).
function prefixEnd(prefix) {
  return prefix.slice(0, -1) + String.fromCharCode(prefix.charCodeAt(prefix.length - 1) + 1);
}

export function createHBaseClient({ baseUrl, timeoutMs = 3000 }) {
  if (!baseUrl) throw new HBaseError('HBase REST base URL is not configured');
  if (new URL(baseUrl).protocol !== 'http:') throw new HBaseError('HBase REST base URL must be http://');

  // Keep connections to HBase REST open between requests (until the server closes them),
  // instead of reconnecting for every query. In Lambda this lives as long as the container.
  const agent = new http.Agent({ keepAlive: true });

  // One GET request (the client only ever reads). Resolves to {status, headers, text, ms}, where
  // ms runs from the moment the connection is ready (new or reused) to the end of the response,
  // so it never includes connection setup.
  function send(path) {
    return new Promise((resolve, reject) => {
      let started;
      const req = http.request(
        new URL(path, baseUrl),
        {
          agent,
          timeout: timeoutMs,
          headers: { Accept: 'application/json' },
        },
        (res) => {
          const chunks = [];
          res.on('data', (chunk) => chunks.push(chunk));
          res.on('error', reject);
          res.on('end', () =>
            resolve({
              status: res.statusCode,
              headers: res.headers,
              text: Buffer.concat(chunks).toString('utf8'),
              ms: performance.now() - started,
            }),
          );
        },
      );
      req.on('socket', (socket) => {
        if (socket.connecting) socket.once('connect', () => (started = performance.now()));
        else started = performance.now();
      });
      req.on('timeout', () => req.destroy(new Error(`no response within ${timeoutMs} ms`)));
      req.on('error', (err) => {
        err.reusedSocket = req.reusedSocket;
        reject(err);
      });
      req.end();
    });
  }

  async function get(path) {
    try {
      return await send(path);
    } catch (err) {
      // A kept-alive connection may have been closed by the server while idle (or while Lambda
      // was frozen). Retrying a read on a fresh connection is safe.
      if (err.reusedSocket && err.code === 'ECONNRESET') {
        try {
          return await send(path);
        } catch (retryErr) {
          err = retryErr;
        }
      }
      throw new HBaseError(`HBase REST request failed: ${err.message}`);
    }
  }

  // Returns {cells, ms}: cells is {column: Buffer}, or null if the row does not exist;
  // ms is the HBase REST round trip, excluding connection setup.
  async function getRow(table, key) {
    assertTable(table);
    const res = await get(`/${table}/${encodeURIComponent(key)}`);
    if (res.status === 404) return { cells: null, ms: res.ms };
    if (res.status !== 200) throw new HBaseError(`HBase REST GET returned ${res.status}`);
    const { Row = [] } = JSON.parse(res.text);
    return { cells: Row.length ? decodeRow(Row[0]).cells : null, ms: res.ms };
  }

  // One page of the rows whose keys start with `prefix`, in key order: {rows: [{key, cells}], next}.
  // To get the following page, pass `next` back as `after`; `next` is null on the last page.
  // `next` is a key cursor (the last key returned): HBase REST's stateless scan resumes right
  // after it, so nothing is kept open between pages. (Its stateful /scanner API isn't used: it
  // batches by cells, so a row can be split across fetches.)
  async function scanPrefix(table, prefix, { pageSize, after = null, columns = [] } = {}) {
    assertTable(table);
    if (!isValidScanPrefix(prefix)) throw new HBaseError('Invalid scan prefix');
    if (!Number.isInteger(pageSize) || pageSize < 1) throw new HBaseError('pageSize must be a positive integer');
    // The cursor only moves the start of the scan, and HBase REST still applies the prefix, so a
    // tampered cursor can skip rows but never reach outside the prefix.
    if (after !== null && (typeof after !== 'string' || !after.startsWith(prefix))) {
      throw new HBaseError('Invalid scan cursor');
    }

    // One row more than a page: if it arrives, there is another page.
    const query = new URLSearchParams({ limit: pageSize + 1, endrow: prefixEnd(prefix) });
    if (after !== null) {
      query.set('startrow', after);
      query.set('includeStartRow', 'false');
    }
    for (const column of columns) query.append('column', column);

    const res = await get(`/${table}/${prefix}*?${query}`);
    if (res.status !== 200) throw new HBaseError(`HBase REST scan returned ${res.status}`);
    const { Row = [] } = JSON.parse(res.text);
    const rows = Row.slice(0, pageSize).map(decodeRow);
    return { rows, next: Row.length > pageSize ? rows.at(-1).key : null };
  }

  // Closes kept-alive connections (tests and scripts; Lambda never needs to).
  function close() {
    agent.destroy();
  }

  return { getRow, scanPrefix, close };
}