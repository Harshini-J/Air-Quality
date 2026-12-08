// Framework-agnostic request handlers: plain inputs in, {status, body} out.
// Adapters (Lambda, Express) translate their own request/response shapes.

import { isAllowedTable, isValidScanPrefix } from './hbase.js';

// ---------- Generic row access: GET /api/tables/{table}/rows[/{key}] ----------
// For students' own views: any allowlisted table (see TABLES in hbase.js), read-only. A row comes
// back as {key, columns: {"family:qualifier": value}}.

// Rows per page of a prefix scan. Clients read further pages with `next`, so this sets the size
// of each response, not how many rows a client can read.
export const ROWS_PER_PAGE = 100;

const utf8 = new TextDecoder('utf-8', { fatal: true });
const CONTROL_CHARS = /[\u0000-\u0008\u000e-\u001f\u007f]/;

// Values are bytes. Text comes back as a string. An 8-byte value that isn't text is read as an
// HBase counter (a big-endian long), as a number. Anything else comes back as hex, like "0xff",
// and the client has to know what it means.
export function decodeValue(bytes) {
  try {
    const text = utf8.decode(bytes);
    if (!CONTROL_CHARS.test(text)) return text;
  } catch {
    // Not valid UTF-8, so not text.
  }
  if (bytes.length === 8) {
    const n = bytes.readBigInt64BE(0);
    return Number.isSafeInteger(Number(n)) ? Number(n) : n.toString();
  }
  return `0x${bytes.toString('hex')}`;
}

const rowJson = (key, cells) => ({
  key,
  columns: Object.fromEntries(Object.entries(cells).map(([column, bytes]) => [column, decodeValue(bytes)])),
});

// The cursor is opaque to clients: the last key of the page, base64url-encoded.
const encodeCursor = (key) => Buffer.from(key, 'utf8').toString('base64url');
function decodeCursor(cursor, prefix) {
  if (cursor === undefined) return null;
  const key = Buffer.from(String(cursor), 'base64url').toString('utf8');
  return encodeCursor(key) === cursor && key.startsWith(prefix) ? key : undefined;
}

const unknownTable = (table) => ({ status: 404, body: { error: `Unknown table: ${table}` } });
const unavailable = { status: 502, body: { error: 'The data is temporarily unavailable. Please try again.' } };

export async function getTableRow({ table, key }, { hbase, log = console }) {
  if (!isAllowedTable(table)) return unknownTable(table);
  if (typeof key !== 'string' || key === '') return { status: 400, body: { error: 'Give a row key.' } };
  let cells;
  try {
    ({ cells } = await hbase.getRow(table, key));
  } catch (err) {
    log.error('getTableRow: HBase lookup failed', err);
    return unavailable;
  }
  if (!cells) return { status: 404, body: { error: `No row ${key} in ${table}.` } };
  return { status: 200, body: rowJson(key, cells) };
}

export async function scanTableRows({ table, prefix, cursor }, { hbase, log = console }) {
  if (!isAllowedTable(table)) return unknownTable(table);
  if (!isValidScanPrefix(prefix)) {
    return { status: 400, body: { error: 'Give a prefix of letters, digits, _ or -, e.g. ?prefix=17031.' } };
  }
  const after = decodeCursor(cursor, prefix);
  if (after === undefined) return { status: 400, body: { error: 'Invalid cursor.' } };
  let page;
  try {
    page = await hbase.scanPrefix(table, prefix, { pageSize: ROWS_PER_PAGE, after });
  } catch (err) {
    log.error('scanTableRows: HBase scan failed', err);
    return unavailable;
  }
  return {
    status: 200,
    body: {
      rows: page.rows.map(({ key, cells }) => rowJson(key, cells)),
      next: page.next === null ? null : encodeCursor(page.next),
    },
  };
}