import http from 'k6/http';
import exec from 'k6/execution';
import { Counter, Rate, Trend } from 'k6/metrics';

const rate = Number(__ENV.RATE || 100);
const seconds = Number(__ENV.SECONDS || 60);
const testId = __ENV.TEST_ID;

if (!testId) {throw new Error('TEST_ID is required');}

const accepted = new Counter('accepted');
const errors = new Rate('api_errors');
const latency = new Trend('accepted_latency_ms', true);

const codes = [0, 202, 400, 404, 409, 422, 429, 500, 502, 503, 504];
const statuses = Object.fromEntries(
  codes.map(code => [code, new Counter(`status_${code}`)]));

const other = new Counter('status_other');

export const options = {
  scenarios: {
    arrivals: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: `${seconds}s`,
      gracefulStop: '15s',
      preAllocatedVUs: Number(__ENV.VUS || 200),
    },
  },

  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
  thresholds: __ENV.WARMUP === '1' ? {} : {
    http_req_duration: ['p(95)<=100'],
    api_errors: ['rate<=0.01'],
    dropped_iterations: ['count==0'],
  },
};

export default function () {
  const i = exec.scenario.iterationInTest;
  const key = `${testId}-${i}`;
  const started = Date.now();

  const response = http.post('http://nginx/notifications',
    JSON.stringify({
      user_id: `user-${(i * 48271 + 20261204) % 10000}`,
      channel: ['email', 'sms', 'push'][i % 3],
      message: 'Load test ' + 'x'.repeat(256),
    }),
    {
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': key,
      },
      timeout: '10s',
    }
  );

  const elapsed = Date.now() - started;
  (statuses[response.status] || other).add(1);

  let body;
  let ok = false;

  if (response.status === 202) {
    try {
      body = response.json();
      ok = (typeof body.id === 'string' && body.replayed === false);
    } catch (_) {}
  }

  accepted.add(ok ? 1 : 0);
  errors.add(!ok);
  if (ok) {latency.add(elapsed);}
}

export function handleSummary(data) {
  const metrics = data.metrics;
  const timing = metrics.accepted_latency_ms?.values || {};
  const allTiming = metrics.http_req_duration?.values || {};

  const result = {
    test_id: testId,

    requests: metrics.http_reqs?.values.count || 0,
    request_rps: metrics.http_reqs?.values.rate || 0,
    accepted: metrics.accepted?.values.count || 0,
    accepted_rps: metrics.accepted?.values.rate || 0,
    error_rate: metrics.api_errors?.values.rate ?? 1,
    target_rps: rate,
    scheduled_seconds: seconds,

    p50_ms: allTiming.med ?? null,
    p95_ms: allTiming['p(95)'] ?? null,
    p99_ms: allTiming['p(99)'] ?? null,
    accepted_p95_ms: timing['p(95)'] ?? null,

    dropped_iterations: metrics.dropped_iterations?.values.count || 0,
    statuses: Object.fromEntries(
      [...codes, 'other'].map(code => [code, metrics[`status_${code}`]?.values.count || 0])
    ),
  };

  return {
    stdout: JSON.stringify(result) + '\n', [`/results/${__ENV.RESULT_NAME}.json`]:
      JSON.stringify({ result, metrics }, null, 2),
  };
}