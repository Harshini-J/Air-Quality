import { test } from 'node:test';
import assert from 'node:assert/strict';

import { json, withOriginCheck } from './http.js';

const ok = async () => json(200, { ok: true });

test('withOriginCheck passes requests carrying the CloudFront secret', async () => {
  const handler = withOriginCheck(ok, 's3cret');
  const res = await handler({ headers: { 'x-origin-verify': 's3cret' } });
  assert.equal(res.statusCode, 200);
});

test('withOriginCheck rejects missing or wrong secrets with 403', async () => {
  const handler = withOriginCheck(ok, 's3cret');
  for (const headers of [undefined, {}, { 'x-origin-verify': 'nope' }, { 'x-origin-verify': 's3cret-but-longer' }]) {
    assert.equal((await handler({ headers })).statusCode, 403);
  }
});

test('withOriginCheck refuses to start without a configured secret', () => {
  assert.throws(() => withOriginCheck(ok, ''));
});
