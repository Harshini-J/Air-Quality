// Local development only: an Express adapter over core/ so the SPA can run against
// mock-hbase.js (or any HBase REST server at HBASE_REST_URL). Not deployed.

import express from 'express';

import { createHBaseClient } from '../core/hbase.js';
import { getTableRow, scanTableRows } from '../core/handlers.js';

const port = Number(process.env.PORT ?? 3000);
const hbase = createHBaseClient({ baseUrl: process.env.HBASE_REST_URL ?? 'http://localhost:8070' });

const app = express();

app.get('/api/tables/:table/rows/:key', async (req, res) => {
  const { status, body } = await getTableRow(req.params, { hbase });
  res.status(status).set('Cache-Control', 'no-store').json(body);
});

app.get('/api/tables/:table/rows', async (req, res) => {
  const { prefix, cursor } = req.query;
  const { status, body } = await scanTableRows({ table: req.params.table, prefix, cursor }, { hbase });
  res.status(status).set('Cache-Control', 'no-store').json(body);
});

app.listen(port, () => {
  console.log(`dev API on http://localhost:${port} → HBase ${process.env.HBASE_REST_URL ?? 'http://localhost:8070'}`);
});