'use strict';

async function api(path, body) {
  const response = await fetch('/api/' + path, {
    method: body === undefined ? 'GET' : 'POST',
    headers: body === undefined ? {} : {'Content-Type': 'application/json'},
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(15000)
  });
  let data;
  try {
    data = await response.json();
  } catch {
    throw new Error('Response could not be read. The operation may have completed.');
  }
  if (!response.ok) {
    const error = new Error(data.error || 'Request failed');
    error.status = response.status;
    error.ambiguous = data.ambiguous;
    throw error;
  }
  return data;
}
