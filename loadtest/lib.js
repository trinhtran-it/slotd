// Shared helpers for the k6 scenarios.
import http from 'k6/http';

export const BASE = __ENV.BASE_URL || 'http://localhost:8080';

// Setup requests succeed with 200/201, whatever a scenario's own response callback expects.
const json = { headers: { 'Content-Type': 'application/json' }, responseCallback: http.expectedStatuses(200, 201) };

// uuid returns a random v4 UUID (customer IDs and idempotency keys; not for security).
export function uuid() {
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, (c) => {
    const r = (Math.random() * 16) | 0;
    return (c === 'x' ? r : (r & 0x3) | 0x8).toString(16);
  });
}

function must(res, status, what) {
  if (res.status !== status) {
    throw new Error(`${what}: HTTP ${res.status} ${res.body}`);
  }
  return res;
}

// createProvider creates a provider with the given weekly rules
// (e.g. [{weekday: 'monday', start: '09:00', end: '17:00'}]) and returns its id.
export function createProvider(name, timezone, rules) {
  const p = must(http.post(`${BASE}/v1/providers`, JSON.stringify({ name, timezone }), json), 201, 'create provider').json();
  must(http.put(`${BASE}/v1/providers/${p.id}/availability`, JSON.stringify({ rules }), json), 200, 'set availability');
  return p.id;
}

// holdRequest builds the params for POST /v1/bookings.
export function holdRequest(providerId, start, minutes, tags) {
  return {
    method: 'POST',
    url: `${BASE}/v1/bookings`,
    body: JSON.stringify({ provider_id: providerId, customer_id: uuid(), start, duration: minutes }),
    params: { headers: { 'Content-Type': 'application/json', 'Idempotency-Key': uuid() }, tags },
  };
}

export function confirmRequest(bookingId) {
  return {
    method: 'POST',
    url: `${BASE}/v1/bookings/${bookingId}/confirm`,
    params: { headers: { 'Idempotency-Key': uuid() } },
  };
}

export const allDays = ['monday', 'tuesday', 'wednesday', 'thursday', 'friday', 'saturday', 'sunday'];
