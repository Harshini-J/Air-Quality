// Shared helpers for API Gateway HTTP API (payload v2) Lambda adapters.

import { timingSafeEqual } from 'node:crypto';

export function json(status, body, headers = {}) {
  return {
    statusCode: status,
    headers: { 'content-type': 'application/json; charset=utf-8', ...headers },
    body: JSON.stringify(body),
  };
}

function secretsMatch(given, expected) {
  const a = Buffer.from(given ?? '');
  const b = Buffer.from(expected);
  return a.length === b.length && timingSafeEqual(a, b);
}

// CloudFront adds X-Origin-Verify to every origin request; anything without it
// came straight to the API Gateway URL and is rejected.
export function withOriginCheck(handler, secret = process.env.ORIGIN_VERIFY_SECRET) {
  if (!secret) throw new Error('ORIGIN_VERIFY_SECRET is not set');
  return async (event) => {
    if (!secretsMatch(event.headers?.['x-origin-verify'], secret)) {
      return json(403, { error: 'Forbidden' });
    }
    return handler(event);
  };
}