// Scenario (b): "hot slot". 500 virtual users fight for one slot at a time.
//
// Every second is a round with a fresh one-hour slot; all 500 VUs try to hold
// the round's slot as fast as they can. Exactly one hold per round may win
// (201); every other attempt must get 409 slot_taken. Anything else (5xx,
// deadlock, timeout) fails the run.
//
//   k6 run loadtest/hot_slot.js         # 500 VUs, 30s
import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';
import { createProvider, holdRequest, allDays } from './lib.js';

export const options = {
  scenarios: {
    hot_slot: { executor: 'constant-vus', vus: Number(__ENV.VUS || 500), duration: __ENV.DURATION || '30s' },
  },
  thresholds: {
    http_req_failed: ['rate==0'], // 201 and 409 are the expected outcomes (see setResponseCallback)
    checks: ['rate==1'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

http.setResponseCallback(http.expectedStatuses(201, 409));

const won = new Counter('holds_won');
const conflict = new Counter('holds_conflict');
const BASE_SLOT = Date.UTC(2031, 0, 6); // far future, one slot per round

export function setup() {
  const rules = allDays.map((weekday) => ({ weekday, start: '00:00', end: '24:00' }));
  return { providerId: createProvider('Load test (hot slot)', 'UTC', rules), t0: Date.now() };
}

export default function (data) {
  const round = Math.floor((Date.now() - data.t0) / 1000);
  const start = new Date(BASE_SLOT + round * 3600 * 1000).toISOString();
  const req = holdRequest(data.providerId, start, 60, { name: 'hold' });
  const res = http.post(req.url, req.body, req.params);
  if (res.status === 201) won.add(1);
  if (res.status === 409) conflict.add(1);
  check(res, {
    '201 won or 409 slot_taken': (r) => r.status === 201 || (r.status === 409 && r.json('code') === 'slot_taken'),
  });
}

export function teardown(data) {
  // Printed for the record; the database check in docs/performance.md verifies one winner per slot.
  console.log(`provider ${data.providerId}: ${Math.ceil((Date.now() - data.t0) / 1000)} rounds`);
}
