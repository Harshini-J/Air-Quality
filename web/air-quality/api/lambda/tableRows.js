// GET /api/tables/{table}/rows/{key}         — one row
// GET /api/tables/{table}/rows?prefix=17031   — a page of rows; then &cursor=<next> for more
// Lambda adapter over core/handlers.getTableRow and scanTableRows.

import { getTableRow, scanTableRows } from '../core/handlers.js';
import { createHBaseClient } from '../core/hbase.js';
import { json, withOriginCheck } from './http.js';

// Created once per container and reused across warm invocations.
const hbase = createHBaseClient({ baseUrl: process.env.HBASE_REST_URL });

export const handler = withOriginCheck(async (event) => {
  const { table, key } = event.pathParameters ?? {};
  const { prefix, cursor } = event.queryStringParameters ?? {};
  const { status, body } =
    key === undefined
      ? await scanTableRows({ table, prefix, cursor }, { hbase })
      : await getTableRow({ table, key }, { hbase });
  return json(status, body, { 'cache-control': 'no-store' });
});