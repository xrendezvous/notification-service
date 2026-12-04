import http from 'k6/http';
import exec from 'k6/execution';
import { Counter, Rate, Trend } from 'k6/metrics';

const rate = Number(__ENV.RATE || 500);
const seconds = Number(__ENV.SECONDS || 60);
const testId = __ENV.TEST_ID;

if (!testId) {throw new Error('Set TEST_ID to a unique value');}

const accepted = new Counter('accepted');
const errors = new Rate('api_errors');
const acceptedLatency = new Trend('accepted_latency_ms', true);

export const options = {
  scenarios: {
    arrivals: {
      executor: 'constant-arrival-rate',
      rate, timeUnit: '1s', duration: `${seconds}s`, gracefulStop: '15s',
      preAllocatedVUs: Number(__ENV.VUS || 200)}},

  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],

  thresholds: __ENV.WARMUP === '1' ? {} : {
        accepted_latency_ms: ['p(95)<=100'],
        api_errors: ['rate<=0.01'],
        dropped_iterations: ['count==0'],
      },
};

export default function () {
  const i = exec.scenario.iterationInTest;
  const payload = JSON.stringify({
    user_id: `user-${(i * 48271 + 20261204) % 10000}`,
    channel: ['email', 'sms', 'push'][i % 3],
    message: 'Load test ' + 'x'.repeat(256),
  });

  const start = Date.now();
  const response = http.post('http://nginx/notifications', payload,
    {
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': `${testId}-${i}`,
      }, timeout: '10s',
    }
  );

  const elapsed = Date.now() - start;
  let ok = false;
  if (response.status === 202) {
    try {
      const body = response.json();
      ok = typeof body.id === 'string' && body.replayed === false;
    } catch (_) {
      // Invalid JSON is counted as an unsuccessful request.
    }
  }

  accepted.add(ok ? 1 : 0);
  errors.add(!ok);
  if (ok) {
    acceptedLatency.add(elapsed);
  }
}

export function handleSummary(data) {
  const m = data.metrics;
  const latency = m.accepted_latency_ms?.values || {};

  const result = {
    test_id: testId,
    api_replicas: Number(__ENV.API_REPLICAS || 1),
    target_rps: rate,
    scheduled_seconds: seconds,

    requests:
      m.http_reqs?.values.count || 0,
    request_rps:
      m.http_reqs?.values.rate || 0,
    accepted:
      m.accepted?.values.count || 0,
    accepted_rps:
      m.accepted?.values.rate || 0,
    error_rate:
      m.api_errors?.values.rate ?? 1,
    p50_ms:
      latency.med ?? null,
    p95_ms:
      latency['p(95)'] ?? null,
    p99_ms:
      latency['p(99)'] ?? null,
    dropped_iterations:
      m.dropped_iterations?.values.count || 0,
  };

  return {
    stdout:
      JSON.stringify(result, null, 2) + '\n',
    [`/results/${__ENV.RESULT_NAME || testId}.json`]:
      JSON.stringify({result, metrics: m}, null, 2)
  };
}