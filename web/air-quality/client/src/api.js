// Relative URLs only: Vite proxies /api in dev, CloudFront routes it in production.

// For errors whose body has no message of ours: WAF blocks (403) and throttling (429).
const MESSAGES = {
  403: 'Too many requests from your network. Please wait a few minutes and try again.',
  429: 'Too many requests. Please wait a few minutes and try again.',
};

async function request(url, options) {
  let res;
  try {
    res = await fetch(url, options);
  } catch {
    throw new Error('Could not reach the server. Check your connection and try again.');
  }
  const body = await res.json().catch(() => ({}));
  if (res.ok) return body;

  const err = new Error(body.error ?? MESSAGES[res.status] ?? 'Something went wrong. Please try again.');
  err.status = res.status;
  throw err;
}

// One row of an allowlisted HBase table, by key...
export function fetchRow(table, key) {
  return request(`/api/tables/${encodeURIComponent(table)}/rows/${encodeURIComponent(key)}`);
}

// ...or one page of the rows whose keys start with `prefix`: {rows, next}. To get the following
// page, call again with `next` as the cursor; it is null on the last page.
export function fetchRows(table, prefix, cursor) {
  const query = new URLSearchParams({ prefix });
  if (cursor) query.set('cursor', cursor);
  return request(`/api/tables/${encodeURIComponent(table)}/rows?${query}`);
}