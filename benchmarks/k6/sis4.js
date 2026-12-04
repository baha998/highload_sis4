import http from 'k6/http';
import { sleep } from 'k6';
import { Rate, Trend } from 'k6/metrics';
import exec from 'k6/execution';

const mode = __ENV.MODE || 'reads';
const base = __ENV.BASE_URL || 'http://localhost:8080';
const products = Number(__ENV.PRODUCTS || 50000);
const rate = Number(__ENV.RATE || 240);
const seconds = Number(__ENV.SECONDS || 36);
const bucketSeconds = Number(__ENV.BUCKET_SECONDS || 10);
const peak = Number(__ENV.PEAK || 2300);
const stampedeVUs = Number(__ENV.STAMPEDE_VUS || 128);
const waves = Number(__ENV.WAVES || 6);
const stages = [
  { duration: '30s', target: 100 },
  { duration: '40s', target: peak },
  { duration: '80s', target: peak },
  { duration: '30s', target: 100 },
];

const reads = mode === 'stampede'
  ? { executor: 'per-vu-iterations', vus: stampedeVUs, iterations: waves, maxDuration: '20s', exec: 'read' }
  : mode === 'hpa'
    ? { executor: 'ramping-arrival-rate', startRate: 100, timeUnit: '1s', stages,
        preAllocatedVUs: 180, maxVUs: 800, gracefulStop: '5s', exec: 'read' }
    : { executor: 'constant-arrival-rate', rate, timeUnit: '1s', duration: `${seconds}s`,
        preAllocatedVUs: 40, maxVUs: 280, gracefulStop: '5s', exec: 'read' };

export const options = {
  discardResponseBodies: true,
  scenarios: mode === 'es'
    ? { reads, writes: { executor: 'constant-arrival-rate', rate: 2, timeUnit: '1s',
        duration: `${seconds}s`, preAllocatedVUs: 4, maxVUs: 20, gracefulStop: '5s', exec: 'write' } }
    : { reads },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'count'],
  systemTags: ['name', 'method', 'status', 'scenario', 'expected_response'],
};

const routes = ['all', 'card', 'listing', 'search', 'write'];
const stageEnds = [30, 70, 150, 180];
const stageLabels = ['warm', 'ramp', 'peak', 'cool'];
const buckets = Math.ceil((mode === 'hpa' ? 180 : seconds) / bucketSeconds);
const scopes = ['total', ...Array.from({length: buckets}, (_, i) => `w${i}`), ...stageLabels];
const metrics = Object.fromEntries(scopes.map(scope => [scope, Object.fromEntries(routes.map(route => {
  const id = `${scope}_${route}`;
  return [route, {
    latency: new Trend(`sis4_latency_${id}`, true),
    errors: new Rate(`sis4_error_${id}`),
    unavailable: new Rate(`sis4_503_${id}`),
    limited: new Rate(`sis4_429_${id}`),
  }];
}))]));

function hash(x) {
  x = Math.imul(x ^ (x >>> 16), 0x45d9f3b);
  x = Math.imul(x ^ (x >>> 16), 0x45d9f3b);
  return (x ^ (x >>> 16)) >>> 0;
}

function record(scope, route, response) {
  const m = metrics[scope][route];
  const success = response.status === 200;
  m.latency.add(response.timings.duration);
  m.errors.add(!success);
  m.unavailable.add(response.status === 503);
  m.limited.add(response.status === 429);
}

function observe(route, response, started) {
  const second = Math.max(0, (started - exec.scenario.startTime) / 1000);
  const window = `w${Math.min(buckets - 1, Math.floor(second / bucketSeconds))}`;
  for (const scope of ['total', window]) {
    record(scope, route, response);
    record(scope, 'all', response);
  }
  if (mode === 'hpa') {
    const stage = stageLabels[stageEnds.findIndex(end => second < end)] || 'cool';
    record(stage, route, response);
    record(stage, 'all', response);
  }
}

export function setup() {
  const setupAt = Date.now();
  console.log(`SIS4_SETUP_UTC_MS=${setupAt}`);
  return { release: setupAt + 1600 };
}

export function read(data) {
  const n = exec.scenario.iterationInTest + 8675309;
  const bucket = hash(n) % 100;
  let route = 'card';
  let path;
  if (mode === 'stampede') {
    const wave = exec.vu.iterationInScenario;
    const wait = data.release + wave * 700 - Date.now();
    if (wait > 0) sleep(wait / 1000);
    path = '/v1/products/' + (products - 2000 - wave);
  } else if ((mode === 'es' && bucket < 30) || (mode === 'bulkhead' && bucket < 85)) {
    route = 'search';
    path = '/v1/search?q=wireless+headphones&brand_id=1&max_price=10000&limit=20';
  } else if (!['es', 'bulkhead', 'rate'].includes(mode) && bucket < 20) {
    route = 'listing';
    path = '/v1/categories/' + (9 + hash(n + 123) % 120) + '/products?limit=20';
  } else {
    path = '/v1/products/' + (1 + hash(n + 313) % 256);
    if (__ENV.FRESH === 'true') path += '?fresh=true';
  }
  const start = Date.now();
  observe(route, http.get(base + path, {tags: {name: route}, timeout: '4s'}), start);
}

export function write() {
  const id = products - 999 + exec.scenario.iterationInTest % 1000;
  const start = Date.now();
  const first = http.get(`${base}/v1/products/${id}?fresh=true`,
    {responseType: 'text', tags: {name: 'write_version'}, timeout: '4s'});
  if (first.status !== 200) {
    observe('write', first, start);
    return;
  }
  const next = JSON.stringify({version: first.json('version'), price: first.json('price') + 1});
  const patch = http.patch(`${base}/v1/products/${id}`, next,
    {headers: {'Content-Type': 'application/json'}, tags: {name: 'write'}, timeout: '4s'});
  observe('write', patch, start);
}

export function handleSummary(data) {
  return { [__ENV.SUMMARY_PATH]: JSON.stringify(data, null, 2) + '\n' };
}
