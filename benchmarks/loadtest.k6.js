// AegisFlow load test — k6
//
// Three scenarios, all against a running gateway (LLM_PROVIDER=mock recommended):
//
//   idempotency  concurrent duplicates of one X-Idempotency-Key: exactly one
//                workflow may be created per key; everyone else must see a
//                replay (202 idempotent_replay=true) or an in-flight 409.
//   llm_cache    semantic cache hit ratio on POST /internal/v1/llm/chat:
//                a pool of near-duplicate prompts (expected hits) plus a
//                share of unique prompts (expected misses).
//   e2e          end-to-end: evaluate a transaction and poll until the agent's
//                verdict lands; measures time-to-verdict and throughput.
//
// Run (see README.md "Load testing"):
//   k6 run -e PROFILE=smoke benchmarks/loadtest.k6.js
//   PROFILE=full BASE_URL=http://localhost:8080 k6 run benchmarks/loadtest.k6.js
//
// Expected-status note: 409/422/429 are legitimate outcomes for duplicate or
// throttled requests, so the k6 "failed request" rate only counts >= 500.

import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

// ------------------------------------------------------------------ configuration

const BASE_URL = (__ENV.BASE_URL || 'http://localhost:8080').replace(/\/+$/, '');
const PROFILE = (__ENV.PROFILE || 'smoke').toLowerCase();

// llm_cache scenario
const CACHE_BYPASS = (__ENV.CACHE_BYPASS || 'false') === 'true';
const PROMPT_POOL = parseInt(__ENV.PROMPT_POOL || '50', 10);
const UNIQUE_PROMPT_RATIO = parseFloat(__ENV.UNIQUE_PROMPT_RATIO || '0.1'); // 0..1

// idempotency scenario
const BURST = parseInt(__ENV.BURST || '6', 10); // concurrent duplicates per key

// e2e scenario
const E2E_TIMEOUT_S = parseFloat(__ENV.E2E_TIMEOUT || '30');
const POLL_S = parseFloat(__ENV.POLL || '0.1');

const TERMINAL = new Set([
  'AUTO_APPROVED', 'AUTO_REJECTED', 'REQUIRES_HITL_APPROVAL', 'HITL_APPROVED', 'HITL_REJECTED',
]);

// 4xx outcomes below are valid dispositions, not failures.
http.setResponseCallback(http.expectedStatuses(200, 202, 400, 404, 409, 413, 422, 429, 499));

// ------------------------------------------------------------------------ metrics

const idemCreations = new Counter('aegis_idempotency_creations_total');
const idemReplays = new Counter('aegis_idempotency_replays_total');
const idemConflicts = new Counter('aegis_idempotency_conflicts_total');
const idemKeysOk = new Rate('aegis_idempotency_keys_ok'); // exactly one creation per key

const cacheHits = new Counter('aegis_cache_hits_total'); // .add(v, {kind: pool|unique})
const cacheMisses = new Counter('aegis_cache_misses_total');
const cacheHitRatio = new Rate('aegis_cache_hit_ratio');
const cacheResponsesValid = new Rate('aegis_cache_responses_valid');
// semantic-cache safety: a UNIQUE prompt served from the cache is a stale verdict.
// Approximate similarity is probabilistic, so a small accidental rate is expected
// (the threshold catches systemic staleness, not one-off bucket collisions).
const cacheStaleHits = new Counter('aegis_cache_stale_hits_total');
const cacheStaleHitRatio = new Rate('aegis_cache_stale_hit_ratio');

const e2eSuccess = new Rate('aegis_e2e_success');
const e2eVerdicts = new Counter('aegis_e2e_verdicts_total');
const timeToVerdict = new Trend('aegis_e2e_time_to_verdict', true); // values in ms (k6 time-trend unit)

// ----------------------------------------------------------------------- options

const PROFILES = {
  smoke: {
    idempotency: { executor: 'constant-vus', exec: 'idempotency', vus: 2, duration: '30s', startTime: '0s', gracefulStop: '5s' },
    llm_cache: { executor: 'constant-vus', exec: 'cache', vus: 5, duration: '30s', startTime: '5s', gracefulStop: '5s' },
    e2e: { executor: 'constant-vus', exec: 'e2e', vus: 5, duration: '45s', startTime: '10s', gracefulStop: '30s' },
  },
  full: {
    idempotency: { executor: 'constant-vus', exec: 'idempotency', vus: 10, duration: '2m', startTime: '0s', gracefulStop: '10s' },
    llm_cache: { executor: 'constant-vus', exec: 'cache', vus: 50, duration: '2m', startTime: '10s', gracefulStop: '10s' },
    e2e: {
      executor: 'ramping-vus',
      exec: 'e2e',
      startTime: '20s',
      gracefulStop: '30s',
      stages: [
        { duration: '30s', target: 50 },
        { duration: '60s', target: 100 },
        { duration: '60s', target: 200 },
      ],
    },
  },
};

if (!PROFILES[PROFILE]) {
  throw new Error(`unknown PROFILE "${PROFILE}" (expected smoke|full)`);
}

export const options = {
  scenarios: PROFILES[PROFILE],
  thresholds: {
    http_req_failed: ['rate<0.01'],
    checks: ['rate>0.99'],
    aegis_idempotency_keys_ok: ['rate>0.99'],
    aegis_e2e_success: ['rate>0.95'],
    aegis_cache_responses_valid: ['rate>0.99'],
    aegis_cache_stale_hit_ratio: ['rate<0.02'],
  },
  discardResponseBodies: false,
};

// ------------------------------------------------------------------ data shaping

const CORRIDORS = ['SG_ID', 'MY_SG', 'HK_SG'];

const NOTE_TEMPLATES = [
  'Urgent invoice settlement for offshore consulting services split into partial payment',
  'Monthly rent for march apartment payment to landlord',
  'Supplier payment for electronics components order 4711',
  'Family support remittance for education expenses this semester',
  'Freight and logistics charges for container shipment SG to ID',
  'Consulting fee installment per contract dated last month',
  'Salary payout for offshore contractor november',
  'Utilities reimbursement for shared office space',
  'Insurance premium quarterly installment',
  'Marketing services retainer for regional campaign',
];

function randInt(n) {
  return Math.floor(Math.random() * n);
}

function pick(arr) {
  return arr[randInt(arr.length)];
}

// The gateway's prompt-shaping rules: user-controlled text is neutralised inside
// the <transaction> block; mock scoring reads tx_count_24h / volume_usd_24h.
function evaluatePayload(senderSuffix) {
  const amount = (randInt(900) * 100 + 50).toFixed(2);
  return {
    sender_id: `USR-${100000 + randInt(899999)}`,
    receiver_id: `MERCH-${10000 + randInt(89999)}`,
    corridor: pick(CORRIDORS),
    amount: Number(amount),
    currency: 'USD',
    remittance_notes: `${pick(NOTE_TEMPLATES)} (batch ${senderSuffix})`,
  };
}

function evaluateHeaders(key) {
  return {
    'Content-Type': 'application/json',
    'X-Idempotency-Key': key,
    // One tenant per VU so the per-tenant RATE_LIMIT_RPM cap does not become
    // the bottleneck of the e2e/idempotency scenarios at high VU counts.
    'X-Tenant-ID': `loadtest-vu${__VU}`,
  };
}

// ---------------------------------------------------------------- llm prompts
// The mock embedder is word-hashed, so cosine similarity ~= word overlap. Pool
// prompts therefore share a long narrative and differ only by case reference
// (near-duplicates -> cache hits), while "unique" prompts get a large random
// tail (below the 0.92 threshold -> misses). With a real embedding provider the
// behaviour is similar but the exact ratios will differ.

const PROMPT_SHARED = (
  'Evaluate AML/KYC risk for the cross-border payment below and answer with the required JSON '
  + '(risk_score 0.0-1.0, flags, reasoning, recommended_action). '
  + 'The payment is a cross-border transfer in the SG_ID corridor, settled in USD, booked today. '
  + 'The customer profile shows a long-standing account with verified KYC documents on file and no '
  + 'previous suspicious activity reports. Transaction monitoring context: the sender is a '
  + 'registered business with expected monthly volumes consistent with this payment, and the '
  + 'beneficiary relationship has been reviewed under the corridor due diligence programme.'
);

const PROMPT_POOL_ = Array.from({ length: PROMPT_POOL }, (_, i) => `${PROMPT_SHARED} Case ref ${1000 + i}.`);

// Unique prompts append 60 random hex tokens: with the word-hash mock embedder their
// similarity to any pool entry (~0.8) and to each other (~0.7) stays below the 0.92
// threshold, so they MISS apart from rare bucket-collision luck. A dictionary-based
// tail would make "unique" prompts similar to each other and pollute the measurement.
function uniquePrompt() {
  const tail = Array.from({ length: 60 }, () => Math.floor(Math.random() * 0xffffffff).toString(16)).join(' ');
  return `${PROMPT_SHARED} ${tail}`;
}

// One tenant per VU: each tenant is capped at RATE_LIMIT_RPM (default 60k/min =
// 1000 rps), so a shared tenant would measure the rate limiter, not the cache.
function chatTenant() {
  return `loadtest-cache-vu${__VU}`;
}

function chatPayload(prompt) {
  return JSON.stringify({
    tenant_id: chatTenant(),
    prompt,
    bypass_cache: CACHE_BYPASS,
  });
}

const chatHeaders = { 'Content-Type': 'application/json' };

function safeJson(res) {
  try {
    return res.json();
  } catch (e) {
    return null;
  }
}

// ------------------------------------------------------------------- scenarios

export function setup() {
  const res = http.get(`${BASE_URL}/readyz`);
  check(res, { 'gateway ready': (r) => r.status === 200 }) || (() => {
    throw new Error(`gateway not ready at ${BASE_URL} (is the stack up? run: make up)`);
  })();
}

// idempotency: BURST concurrent requests share one fresh key, then one
// follow-up replay proves the completed fast path.
export function idempotency() {
  const key = `loadtest-idem-${__VU}-${__ITER}-${Date.now()}`;
  const body = JSON.stringify(evaluatePayload(`${__VU}${__ITER}`));
  const headers = evaluateHeaders(key);

  const requests = Array.from({ length: BURST }, () => [
    'POST',
    `${BASE_URL}/api/v1/evaluate-transaction`,
    body,
    { headers },
  ]);
  const responses = http.batch(requests);

  let creations = 0;
  let replays = 0;
  let conflicts = 0;
  let other = 0;

  for (const res of responses) {
    const body2 = safeJson(res);
    if (res.status === 202 && body2 && body2.idempotent_replay === true) {
      replays += 1;
    } else if (res.status === 202) {
      creations += 1;
    } else if (res.status === 409) {
      conflicts += 1; // in-flight guard: valid, means a sibling is mid-creation
    } else {
      other += 1;
    }
  }

  idemCreations.add(creations);
  idemReplays.add(replays);
  idemConflicts.add(conflicts);

  // Follow-up replay: once the winner has committed, everyone must observe it.
  let replayConfirmed = false;
  for (let attempt = 0; attempt < 5 && !replayConfirmed; attempt++) {
    sleep(0.2);
    const res = http.post(`${BASE_URL}/api/v1/evaluate-transaction`, body, { headers });
    const body2 = safeJson(res);
    replayConfirmed = res.status === 202 && body2 && body2.idempotent_replay === true;
    if (replayConfirmed) {
      idemReplays.add(1);
      const same = body2.workflow_id !== undefined;
      check(res, { 'replay returns a workflow id': () => same });
    }
  }

  const ok = creations === 1 && other === 0 && replayConfirmed;
  check('burst consistency', {
    'exactly one creation per key': () => creations === 1,
    'no unexpected statuses': () => other === 0,
    'replay eventually confirmed': () => replayConfirmed,
  });
  idemKeysOk.add(ok);
}

// llm_cache: pool prompts should be served from the pgvector semantic cache
// after the first request; unique prompts should miss.
export function cache() {
  const i = __ITER;
  const useUnique = Math.random() < UNIQUE_PROMPT_RATIO;
  const prompt = useUnique ? uniquePrompt() : PROMPT_POOL_[i % PROMPT_POOL];

  const res = http.post(`${BASE_URL}/internal/v1/llm/chat`, chatPayload(prompt), { headers: chatHeaders });
  const body = safeJson(res);

  const valid = res.status === 200
    && body !== null
    && typeof body.cache_hit === 'boolean'
    && body.output !== undefined
    && typeof body.output.risk_score === 'number'
    && body.output.risk_score >= 0 && body.output.risk_score <= 1
    && ['AUTO_APPROVED', 'REQUIRES_HITL_APPROVAL', 'AUTO_REJECTED'].includes(body.output.recommended_action);

  check(res, {
    'chat responded 200': (r) => r.status === 200,
    'risk assessment is valid': () => valid,
  });
  cacheResponsesValid.add(valid);

  if (valid) {
    const hit = body.cache_hit;
    const kind = useUnique ? 'unique' : 'pool';
    cacheHitRatio.add(hit);
    if (hit) {
      cacheHits.add(1, { kind });
      if (useUnique) {
        cacheStaleHits.add(1);
        cacheStaleHitRatio.add(1);
      }
    } else {
      cacheMisses.add(1, { kind });
      }
      if (useUnique) {
        cacheStaleHitRatio.add(0);
      }
    check(res, {
      'unique prompt missed the cache': () => !useUnique || !hit,
    });
  }
}

// e2e: ingest a transaction, poll until the agent verdict is applied, and
// measure the full evaluate -> verdict latency (outbox -> Kafka -> agent ->
// gateway consumer -> Postgres).
export function e2e() {
  const key = `loadtest-e2e-${__VU}-${__ITER}-${Date.now()}`;
  const res = http.post(
    `${BASE_URL}/api/v1/evaluate-transaction`,
    JSON.stringify(evaluatePayload(`${__VU}${__ITER}`)),
    { headers: evaluateHeaders(key) },
  );
  const body = safeJson(res);

  if (!check(res, {
    'accepted for evaluation': (r) => r.status === 202 && body !== null && body.workflow_id !== undefined,
  })) {
    e2eSuccess.add(false);
    return;
  }

  const workflowId = body.workflow_id;
  const start = Date.now();
  let status = 'PENDING_AGENT_REVIEW';
  const maxPolls = Math.ceil(E2E_TIMEOUT_S / POLL_S);
  let polls = 0;

  while (polls < maxPolls) {
    polls += 1;
    sleep(POLL_S);
    const g = http.get(`${BASE_URL}/api/v1/workflows/${workflowId}`);
    const gb = safeJson(g);
    if (g.status !== 200 || gb === null) {
      check('workflow readable', { 'GET returns the workflow': () => false });
      e2eSuccess.add(false);
      return;
    }
    status = gb.status;
    if (TERMINAL.has(status)) {
      timeToVerdict.add(Date.now() - start); // ms (k6 time-trend unit)
      e2eVerdicts.add(1, { status });
      check(g, {
        'verdict applied within timeout': () => true,
        'version advanced': () => gb.version >= 2,
      });
      e2eSuccess.add(true);
      return;
    }
  }

  check('workflow reached a verdict', { [`verdict within ${E2E_TIMEOUT_S}s (last: ${status})`]: () => false });
  e2eSuccess.add(false);
}
