// Scenario (a): read-heavy slot listing.
//
// A busy provider (Europe/Berlin, weekdays 08:00-12:00 and 13:00-20:00) with
// 200 confirmed bookings over four weeks. Each iteration lists a week of
// 30-minute slots starting on a random day, the way a booking page does.
// Closed model: VUS virtual users with no think time, so the result is the
// throughput the API sustains and the latency at that load.
//
//   k6 run loadtest/slots.js            # 50 VUs, 60s
//   VUS=100 DURATION=2m k6 run loadtest/slots.js
import http from 'k6/http';
import { check } from 'k6';
import { BASE, createProvider, holdRequest, confirmRequest } from './lib.js';

export const options = {
  scenarios: {
    slots: { executor: 'constant-vus', vus: Number(__ENV.VUS || 50), duration: __ENV.DURATION || '60s' },
  },
  thresholds: {
    http_req_failed: ['rate<0.001'],
    'http_req_duration{name:slots}': ['p(99)<250'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

const DAY = 24 * 3600 * 1000;
const FIRST_MONDAY = Date.UTC(2030, 2, 4); // 2030-03-04, Berlin is UTC+1

export function setup() {
  const rules = [];
  for (const weekday of ['monday', 'tuesday', 'wednesday', 'thursday', 'friday']) {
    rules.push({ weekday, start: '08:00', end: '12:00' }, { weekday, start: '13:00', end: '20:00' });
  }
  const providerId = createProvider('Load test (slots)', 'Europe/Berlin', rules);

  // 200 bookings: 10 per weekday over 4 weeks, at 08:00Z + 30 min steps (09:00 Berlin onwards).
  const holds = [];
  for (let week = 0; week < 4; week++) {
    for (let day = 0; day < 5; day++) {
      for (let k = 0; k < 10; k++) {
        const start = new Date(FIRST_MONDAY + (week * 7 + day) * DAY + (8 * 60 + k * 30 + (k >= 6 ? 60 : 0)) * 60000);
        holds.push(holdRequest(providerId, start.toISOString(), 30));
      }
    }
  }
  const held = http.batch(holds).filter((r) => r.status === 201).map((r) => r.json().id);
  const confirmed = http.batch(held.map(confirmRequest)).filter((r) => r.status === 200).length;
  if (confirmed !== holds.length) {
    throw new Error(`setup: confirmed ${confirmed} of ${holds.length} bookings`);
  }
  return { providerId };
}

export default function (data) {
  const from = new Date(FIRST_MONDAY + Math.floor(Math.random() * 21) * DAY);
  const to = new Date(from.getTime() + 7 * DAY);
  const res = http.get(
    `${BASE}/v1/providers/${data.providerId}/slots?from=${from.toISOString()}&to=${to.toISOString()}&duration=30`,
    { tags: { name: 'slots' } },
  );
  check(res, {
    'status 200': (r) => r.status === 200,
    'has slots': (r) => r.status === 200 && r.json('slots').length > 0,
  });
}
