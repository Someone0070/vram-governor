# Routing/load-balancing internals: sglang (sgl-router), dynamo (kv-router), production-stack (vLLM router)

All paths are relative to `C:/Users/Sasha/.claude/jobs/3f67d24e/tmp/lbstudy/`.

---

## 1. sglang / sgl-router (Rust)

Crate root: `sglang/sgl-router/src/`. (There is also a newer, half-migrated
`sgl-model-gateway` crate in the same checkout with similar files — the
analysis below is the mature `sgl-router` crate, which is what's wired up and
has the full test suite.)

### 1.1 How a worker is chosen — exact formula

**Power-of-k-choices** (`sgl-router/src/policies/power_of_two.rs`):
- Draws `k` = `--min-load-choices` (default `DEFAULT_MIN_LOAD_CHOICES`, normally 2)
  distinct random candidates from the pool (or the *whole* pool, from a random
  rotation offset, when `k >= pool.len()` — this matters: on a 2-worker fleet
  with default k=2, every request effectively sees the exact minimum, not a
  2-of-N sample) (power_of_two.rs:139-183).
- Picks the least-pressured of the sample via a **linear scan** (never
  `sort_by`, because the comparator is only a pairwise order, not a total
  order — mixing workers with/without a fresh `estimated_prefill_queue_ms`
  makes it intransitive) (power_of_two.rs:131-138, :268-273).
- Comparator `compare_prefill_engines` (`state/load_monitor/engine_ranking.rs:15-36`):
  ```
  if both workers have a fresh, complete native-cache sample:
      cmp(estimated_prefill_queue_ms) else cmp((num_waiting_uncached_tokens, num_waiting_reqs, num_running_reqs))
      .then_with(router_inflight_load)   // tiebreak: router-local in-flight counter
  else:
      cmp(router_inflight_load)          // total fallback when no engine data
  ```
  `estimated_prefill_queue_ms = 1000 * num_waiting_uncached_tokens / prefill_throughput_tokens_per_s`,
  where throughput is derived from two successive samples' `total_prefill_uncached_tokens`
  delta over `total_prefill_busy_us` delta (engine_reported_load.rs:530-547).
- **Queue gate** (optional, `--worker-queue-limit`): before sampling, restrict
  the pool to workers with `num_waiting_reqs < limit` (a worker *at* the limit
  is excluded); if the gate would empty the pool, it falls back to the whole
  pool rather than failing the request (power_of_two.rs:92-116,
  admission.rs:185-196 `queue_gate_admits`). The boundary is strict `<` and an
  **unknown** queue (`None` reading) **admits** (fail-open).

**Cache-aware policy** (`policies/cache_aware.rs`): builds a bounded candidate
set from the router's own radix/prefix-match indexer (`sgl_kv_indexer`
crate), one candidate per worker that matched a non-zero prefix, capped to
`candidate_limit = clamp(cache_candidate_ratio * N, min_workers, max_workers)`
workers (cache_aware.rs:87-100,130-136). Candidates are gated by
`cache_affinity_min_matched_tokens` / `cache_affinity_min_match_ratio`
(cache_aware.rs:117-128), then resolved in `policies/admission.rs::resolve_cache_candidates`:
```
work_floor = candidate with MIN uncached_tokens among admitted (KV-capacity passed) candidates
near_tie_ceiling = work_floor.uncached_tokens + cache_switch_margin_tokens
winner = among candidates within near_tie_ceiling of work_floor,
         the least-pressured one via compare_prefill_engines
         (optionally overridden by a "pressure guard": if one candidate is
          MATERIALLY more pressured — abs AND relative threshold on
          num_waiting_uncached_tokens or estimated_prefill_queue_ms — skip it
          even if it's the raw work_floor)   (admission.rs:607-692,352-378)
```
So: **cache affinity wins within a tie-margin of uncached work; outside that
margin (or when the pressure guard fires inside it), load overrides
affinity.** This is the direct answer to "how load imbalance overrides cache
affinity."

If no cache candidate survives (queue-gate + KV-capacity admission), there's
a **saturation pin**: when every fleet worker's fresh queue reading is at or
above a configurable `saturation_queue_floor`, diversion has no payoff, so the
request is pinned to the least-pressured *rejected* prefix owner rather than
cold-prefilling elsewhere (admission.rs:280-351, `SaturationPin` reason).

**Session-aware** (`policies/session_aware.rs`): sticky session → worker map
(`AffinityStore`, idle-evicted). First touch for a session uses
Power-of-Two to pick+commit; later requests with the same session id reuse
that mapping with a backup candidate and (soft mode) its own pressure-guard
hints (session_aware.rs:71-154).

**Scoring/fused policies** (`policies/scoring/`): a generic `ScoringPolicy`
trait (`scores()` returns per-worker `f32`, argmax or softmax-style
`Selector`), `FusedScorePolicy` sums weighted terms
(`policies/scoring/mod.rs:164-184,377-403`), and `EligibilityFilter`
(`admit()`, with `OnEmpty::{Abstain,Hold}` semantics) runs as hard gates
before scoring (scoring/mod.rs:76-133). `LoadBasedPolicy`
(`policies/load_based.rs`) is one such scorer:
`score = 1 - (load - min_load) / max(span, 1)`, min-max normalized to the
*current* fleet so it never saturates (load_based.rs:29-44); its `load` read
(`CandidateLoads::score_load`, engine_ranking.rs:237-258) uses engine
`num_waiting_reqs + num_running_reqs` from the frozen snapshot **plus**
dispatches that happened after the snapshot was captured
(`slots_acquired_since(captured_at)`), so a burst of requests dispatched
between two scrapes doesn't get invisible to the next decision.
`PrefixCachePolicy` (`policies/scoring/prefix_cache.rs`) scores workers by
fraction of request blocks found in a block-hash `HashTree` fed by KV events.

### 1.2 Engine metrics driving it, and freshness

Engines publish a MessagePack `LoadStat` gauge on a dedicated ZMQ load socket
per `(worker_url, dp_rank)` (`state/load_monitor/engine_reported_load.rs:1-20,199-287`).
Fields (V3/#34608 extension): `num_running_reqs, num_waiting_reqs,
num_waiting_uncached_tokens, num_total_tokens, max_running_requests,
total_prefill_uncached_tokens, total_prefill_busy_us` (engine_reported_load.rs:30-36,80-92).
It is a **gauge, not a delta** — last value wins, no replay (engine_reported_load.rs:12-13).

- **Freshness**: `DEFAULT_FRESHNESS = 5s` (engine_reported_load.rs:297). A
  rank older than that is dropped from the snapshot entirely.
- **All-or-nothing per worker**: if a worker has multiple DP ranks and *any*
  expected rank is stale/missing, the **whole worker** is excluded from the
  native-cache snapshot rather than summing only the fresh ranks (would make
  a partially-silent worker look idle) (engine_reported_load.rs:376-453,
  "partial_freshness_excludes_worker" test).
- **Snapshot is captured once per request** ("immutable fleet-wide view...
  captured once at request ingress", engine_reported_load.rs:94-97) so a
  whole routing decision (propose → admit → resolve) is internally
  consistent even if new scrapes land mid-request.
- Missing/incomplete data → **falls back to router-local in-flight counters**
  (`router_inflight_load`, an atomic incremented/decremented by RAII guards
  around each proxied HTTP request, with a stale-request janitor sweeping
  leaked guards after a timeout) (`state/load_monitor/router_inflight_load.rs:1-100`).

### 1.3 Radix/prefix cache affinity tracking

Router-side tree (`sgl_kv_indexer` crate / `state/kv_events::HashTree`,
referenced from cache_aware.rs:35 and prefix_cache.rs:9): workers push KV
cache events (block hashes added/evicted) over ZMQ; the router maintains a
`HashTree` of block hashes → `{worker_url, dp_rank}` holders
(`policies/scoring/prefix_cache.rs:69-82` `prefix_depths`). A request's token
sequence is chunked into block hashes (`BlockSizeOracle` learns the engine's
block size and unigram/bigram hashing mode) and matched against the tree to
get per-worker matched-depth / matched-blocks. `cache_aware.rs`'s indexer path
(`sgl_kv_indexer::PrefixOutcome::Matched`) is the "official" #33370 contract
keyed by worker **address** (URL), not just `worker_id`.

### 1.4 Admission / queue gates (summary)

Three independent gates compose:
1. **Queue gate** (`--worker-queue-limit`, optional): excludes workers with
   `num_waiting_reqs >= limit` from a sampling/candidate pool, fails open on
   unknown data, and has a second tier so an all-queueing fleet still routes
   (admission.rs:177-212, policies/power_of_two.rs:92-116).
2. **Hard KV-capacity admission** (`is_prefill_admitted` / `is_decode_admitted`,
   admission.rs:555-605): `num_running_reqs+1 <= max_running_requests` AND
   `num_total_tokens + requested <= max_total_num_tokens`, plus optional
   `max_pending_prefill_tokens` per bucket/range. Workers with **no** monitor
   data remain eligible (optimistic).
3. **Router-local in-flight cap** (`policies/scoring/admission.rs::Overloaded`):
   a hard `OnEmpty::Hold` filter rejecting workers at
   `router_inflight_load() >= max_in_flight` — if the *whole* fleet is over
   cap, the request is refused rather than sent to "the least bad" worker
   (scoring/admission.rs:11-52).

### 1.5 Where is the request queue — router or engine?

**The engine queues** (its own continuous-batching scheduler); the router
never buffers requests itself. The router's job is a single-shot
admission/selection decision per incoming HTTP request, which it then
proxies directly; `num_waiting_reqs`/`num_waiting_uncached_tokens` are just
the router's *read* of the engine's live queue depth, used to steer requests
away from already-queueing engines (the admission gates above). If every
admissible worker is "queueing" the router still dispatches (never queues
client requests itself) — see `range_fallback`'s two-tier fallback
(admission.rs:694-740) and the "all_queueing_fleet_still_selects..." tests.

---

## 2. dynamo (Rust `lib/kv-router`, components are Rust+Python)

Root: `dynamo/lib/kv-router/src/`.

### 2.1 Cost function (the "logit") — exact formula

Reference/default implementation, matching the historical Python
`_cost_function`: `scheduling/selector/reference.rs::worker_logit`
(reference.rs:313-463).

For the **prefill** (or load-only) path:
```
raw_prefill_tokens   = active_prefill_tokens(worker) + uncached_tokens   (if worker "available")
                        else isl_tokens                                  (worker busy/unknown)
raw_prefill_blocks   = raw_prefill_tokens / block_size
overlap_credit_blocks = effective_overlap_score_credit * device_overlap_blocks
                       + host_cache_hit_weight * host_overlap_blocks
                       + disk_cache_hit_weight * disk_overlap_blocks
                       + shared_cache_multiplier * remote_blocks
adjusted_prefill_blocks = max(0, raw_prefill_blocks - overlap_credit_blocks)
logit = prefill_load_scale * adjusted_prefill_blocks
        + decode_cost_blocks
        + decode_active_request_weight * active_requests
```
(reference.rs:407-421). Lower logit = better; the picker argmins it
(temperature 0 → hard min with random tie-break; temperature > 0 → softmax
sample, `scheduling/selector/reference.rs:42-91,491-624`).

`effective_overlap_score_credit = overlap_score_credit * decay`, where decay
**softly fades cache-affinity credit as a worker's own prefill backlog grows
beyond the fleet's current minimum**, normalized by this request's size:
```
excess_active_prefill_blocks = (active_prefill_tokens(worker) - min_active_prefill_tokens_in_fleet) / block_size
normalized_prefill_load       = excess_active_prefill_blocks / max(1, request_blocks)
decay = 1 / (1 + overlap_score_credit_decay * normalized_prefill_load)
```
(reference.rs:352-367) — this is the direct "how load imbalance overrides
cache affinity" mechanism: the more backlog a cache-hot worker is carrying
relative to the fleet floor, the less its matched-block credit counts,
continuously (not a hard switch like sglang's tie-margin).

For the **decode** path with `overlap_score_credit == 0` (the normal decode
disaggregation setting): `logit = decode_cost_blocks + active_request_cost_blocks`
(pure load balancing, no cache term). When conditional disagg leaves a
positive overlap credit on decode workers: `logit = max(0, decode_cost_blocks
- overlap_credit_blocks) + active_request_cost_blocks` (reference.rs:380-403).

Config knobs (`scheduling/config.rs` `KvRouterConfig`):
`overlap_score_credit`, `overlap_score_credit_decay`, `prefill_load_scale`,
`shared_cache_multiplier` (default 0.5 if hicache shared storage is
enabled, else 0), `router_temperature`, `host_cache_hit_weight`,
`disk_cache_hit_weight`, `decode_active_request_weight`. All overridable
per-request via `router_config_override`.

Everything is pluggable: production hosts assemble their own `WorkerFilter`
/ `WorkerScorer` / `WorkerPicker` chain (`scheduling/selector/policy.rs`,
`ComposedPolicyState::score_candidates` sums scorer contributions additively,
policy.rs:280-319); the formula above is just the reference/default
composition, not a hardcoded law.

### 2.2 KV event indexing

`lib/kv-router/src/indexer/` — several interchangeable backends
(`concurrent_radix_tree_compressed/`, `cuckoo/`, `approximate_lru.rs`,
`branch_sharded.rs`, `compressed_radix.rs`, `lower_tier*.rs` for host/disk
tiers). The concurrent radix tree (default, see its own `README.md`) indexes
KV block hashes into a trie keyed by `(worker_id, dp_rank)` sets per node,
supports tiered overlap (`device`/`host_pinned`/`disk`,
`scheduling/overlap.rs:14-27` `TierOverlapBlocks`), with LRU-style pruning
for evictions reported by worker KV events. Workers emit block-add/remove
events over a wire protocol (`zmq_wire/`), the router applies them to the
tree in real time so overlap queries are O(matched depth), not O(workers).

### 2.3 Queueing and saturation — the big structural difference from sglang

Dynamo's router **does queue requests itself** (`scheduling/queue.rs`, 5356
lines — this is the core scheduler actor). Doc comment (queue.rs:523-526):
> "Queue that gates scheduling requests behind a capacity check. When all
> workers exceed `threshold_frac` utilisation the request is parked in
> `pending`. When capacity frees up (`update()`), pending requests are
> scheduled in priority order. If queueing is disabled (threshold_frac is
> None), requests are scheduled immediately."

- **Busy test** (`scheduling/policy_config.rs::PolicyClassConfig::worker_is_busy`,
  policy_config.rs:65-73):
  ```
  busy = (prefill_busy_threshold.is_some() && active_tokens > prefill_busy_threshold)
      || (prefill_busy_threshold_frac.is_some() && active_tokens > frac * max_batched_tokens)
  ```
  i.e. an **absolute** active-prefill-token ceiling and/or a **fraction of
  the engine's `max_num_batched_tokens`**; either can trigger queueing.
  Queueing is off entirely (`queueing_enabled() == false`) unless at least
  one threshold is configured.
- Per-worker **queue admission limits** on top of that:
  `request_queue_limit_per_worker`, `raw_isl_token_queue_limit_per_worker`,
  `cached_token_queue_limit_per_worker` — zero on any of these means that
  policy class `never_queues()` (policy_config.rs:56-63), i.e. always uses
  direct admission.
- **Scheduling policy for the parked queue** (who goes first when capacity
  frees up) — `scheduling/policy.rs`, three built-ins:
  - **FCFS** with priority bumps: key = `(strict_priority, priority_jump - arrival_offset)`.
  - **LCFS**: key = `(strict_priority, priority_jump + arrival_offset)` (favors
    newest arrivals; stated as mainly for experiments).
  - **WSPT** (Weighted Shortest Processing Time / Smith's rule): key =
    `(strict_priority, (1 + priority_jump) / max(1, best_effective_prefill_tokens))` —
    shorter (or more cache-hot, since overlap reduces the token estimate)
    requests, and higher-priority ones, jump the parked queue, minimizing
    mean completion time (policy.rs:86-113).
- Capacity-freed notifications are coalesced via a bounded ring buffer +
  "full recheck" flag (`scheduling/queue/capacity.rs`) so admission re-checks
  batch rather than firing one wakeup per worker per tick.

So: **dynamo's router is itself a scheduler with an admission-controlled
priority queue in front of the worker pool** — structurally different from
sglang/vLLM-router, which are stateless per-request proxies that only *read*
the engine's queue depth.

---

## 3. production-stack (vLLM router, Python)

Root: `production-stack/src/vllm_router/`.

### 3.1 Routing logics (`routers/routing_logic.py`)

All are single-shot, synchronous-per-request decisions — **no router-side
request queue**; vLLM's own continuous-batching scheduler queues internally
and exposes `vllm:num_requests_waiting` on `/metrics`.

- `RoundRobinRouter`: pure round robin over a cached sorted endpoint-key.
- `SessionRouter`: consistent-hash ring keyed on a session header/body field
  (`uhashring.HashRing`); falls back to `_qps_routing` (lowest
  `request_stats[url].qps`, treating an unseen URL as "0 load" so it wins
  immediately) if no session id (routing_logic.py:95-118, 232-283).
- `KvawareRouter`: queries an external LMCache controller for the longest
  cached-prefix holder (`LookupMsg`), with a `kv_aware_threshold` (default
  2000 tokens) below which it falls back to session-hash/QPS instead of
  trusting a short/marginal match (routing_logic.py:286-480, line 462-466
  reject condition `matched_tokens < max(len(token_ids) - threshold, 0)`).
- **`LoadAwareRouter`** (subclasses `KvawareRouter`) — the explicit
  cache-vs-load score (routing_logic.py:483-583):
  ```
  relative_load(i) = (load(i) - mean_load) / max(1, mean_load)      # signed, 0 = fleet average
  score(i) = min(matched_tokens, prompt_tokens) / max(prompt_tokens, 1)  -  beta * relative_load(i)
  ```
  `load(i)` = `request_stats[url].in_prefill_requests + in_decoding_requests`
  (**event-driven, not scrape-lagged** — explicitly chosen over `engine_stats`
  for freshness, routing_logic.py:539-551). `beta` default `1.0`
  (`DEFAULT_LOADAWARE_BETA`, overridable via constructor arg or
  `LOADAWARE_BETA` env var, routing_logic.py:67-92). Argmax over all
  endpoints, ties broken by sorted URL (routing_logic.py:603-633). This is
  the cleanest, most directly portable formula of the three systems: one
  dimensionless term for cache benefit, one for relative load, one weight.
- `PrefixAwareRouter`: local (router-side) hash-trie longest-prefix match,
  no eviction modeling; below `prefix_min_match_length` falls back to
  least-in-flight-load (not QPS) (routing_logic.py:852-958).
- `PriorityRouter`: requests below a priority threshold go to the
  least-(in-flight-)loaded engine; others round-robin across *all* engines
  including the "reserved" one, so no engine sits idle (routing_logic.py:961-1072).
- `DisaggregatedPrefill(Orchestrated)Router`: label-based routing to
  prefill-labeled vs decode-labeled endpoint pools; the orchestrated variant
  chains prefill→decode inside one router-handled request.

### 3.2 Engine metrics and freshness

Two parallel signal paths, deliberately different latency:
- **`EngineStats`** (`stats/engine_stats.py`): background thread scrapes each
  engine's Prometheus `/metrics` every `scrape_interval` seconds (constructor
  arg, no engine-side push) and parses
  `vllm:num_requests_running`, `vllm:num_requests_waiting`,
  `vllm:gpu_prefix_cache_hit_rate`, `vllm:gpu_prefix_cache_hits_total`,
  `vllm:gpu_prefix_cache_queries_total`, `vllm:{gpu,kv}_cache_usage_perc`
  (engine_stats.py:29-89). This is explicitly called out as **scrape-lagged**
  and **unused** by `LoadAwareRouter`'s live scoring (routing_logic.py:804-806).
- **`RequestStats`** (`stats/request_stats.py`): purely router-local,
  event-driven counters incremented/decremented at request start / first
  token / completion (no polling at all) — `in_prefill_requests`,
  `in_decoding_requests`, `qps`/`ttft`/latency as sliding-window moving
  averages (`MovingAverageMonitor`, window = `sliding_window_size`).
  This is what `LoadAwareRouter.load_penalty` and `PriorityRouter._engine_load`
  actually read, re-fetched **after** any awaited I/O (tokenize/lookup) via
  `live_request_stats()` so a request doesn't score against a pre-burst
  snapshot (routing_logic.py:527-537, 841-844).

### 3.3 Queueing

**No router-side request queue.** The router makes one routing decision and
proxies immediately; all admission/backpressure is vLLM's own in-engine
scheduler, observed only via `num_requests_waiting`/`num_requests_running` on
the scrape path (and, for `LoadAware`/`Priority`, the live in-flight
counters). There is no analog of dynamo's `queue.rs` capacity-gated parking
queue in production-stack.

---

## What a single-node-per-model llama.cpp fleet should port

Target shape assumed: engines = `llama-server` processes, continuous
batching, N fixed slots, an **engine-side** request queue (llama.cpp already
queues anything beyond free slots), `/slots` exposing per-slot
`is_processing`, `n_prompt_tokens`/cache state, and `/metrics` (Prometheus)
exposing aggregate queue/slot/KV numbers. Same model may run on 2+ GPUs
(replica pool).

Ranked recommendations:

1. **Poll `/slots` on a short interval (≈200–500 ms) per engine, not
   `/metrics`.** `/metrics` on llama.cpp is typically a coarser/cached
   Prometheus endpoint; `/slots` gives per-slot `is_processing`,
   `n_prompt_tokens`/cache id — the fields that drive both admission and
   prefix affinity. Treat a sample older than ~2-3x the poll interval as
   stale and **drop that engine's data entirely for this request** rather
   than averaging in a stale value — this is sglang's load_monitor rule
   (freshness window + all-or-nothing per worker, `engine_reported_load.rs`)
   and it is cheap insurance against routing into an engine whose poller
   died. On missing/stale data, fail back to a router-local in-flight
   counter (increment on dispatch, decrement on completion/error, with a
   stale-request janitor) exactly like sglang's `router_inflight_load` — do
   not treat "no data" as "idle."

2. **Keep the hot-path selection formula this simple, closest to
   production-stack's `LoadAwareRouter`, not dynamo's full composition**:
   given each candidate engine `i` (for a fixed model, across its replicas),
   compute
   ```
   cache_benefit(i) = min(matched_tokens(i), prompt_tokens) / max(prompt_tokens, 1)
   relative_load(i) = (queue_depth(i) - mean_queue_depth) / max(1, mean_queue_depth)
   score(i) = cache_benefit(i) - beta * relative_load(i)
   ```
   where `queue_depth(i)` = `busy_slots(i) + engine_waiting_queue_len(i)`
   (llama.cpp's own queue count, if exposed, else just busy-slot count).
   Route to argmax. One tunable (`beta`), two dimensionless terms — this is
   far easier to operate/tune than sglang's multi-tier
   tie-margin-then-pressure-guard machinery or dynamo's decayed-credit logit,
   and production-stack's own docs frame it as the deliberately simple
   alternative to the others. Only add dynamo-style continuous decay
   (`effective_credit *= 1/(1+decay*excess_backlog/block_size)`) if testing
   shows the hard `beta` term oscillates workers in/out of favor under
   bursty load — the continuous decay is strictly smoother.

3. **Gate admission by free slots first, queue depth second — mirror
   sglang's queue gate, not dynamo's full scheduler.** Since llama.cpp
   already queues server-side, don't rebuild dynamo's router-side priority
   queue (FCFS/LCFS/WSPT `queue.rs`) unless you specifically need
   cross-engine fairness policies the engine can't express; it's a large
   amount of machinery (admission channel, capacity-update coalescing,
   pending-request priority heap) for marginal gain when the engine already
   has continuous batching. Instead, do what sglang does: define a
   **queue-gate threshold** per engine — e.g. "admit only if
   `busy_slots + queued < N_slots + Q`" where `Q` is your over-admission
   budget (your memory notes already call this "over-admission" — so this is
   likely already partially implemented). Use strict `<` on the limit, and
   **fail open** (admit) when an engine's slot data is stale/missing rather
   than blackholing it — exactly sglang's `queue_gate_admits` semantics.
   Keep a second fallback tier: if the gate would reject every engine for
   this model, route to the least-loaded one anyway rather than failing the
   request (sglang's `range_fallback`/"all_queueing_fleet_still_selects").

4. **Recommended queued-beyond-slots budget**: start at `Q = N_slots` (i.e.
   let an engine take on up to 2x its slot count in flight before the gate
   excludes it from new dispatch, same order of magnitude as sglang
   defaults in similar deployments) and tune down if TTFT tail latency
   degrades, tune up if GPUs idle waiting on network/queueing latency. Watch
   `n_prompt_tokens` sums too: a cheap additional gate is "reject if
   projected prefill backlog (sum of queued prompt tokens) exceeds X *
   context window," analogous to dynamo's `prefill_busy_threshold_frac *
   max_num_batched_tokens` — this catches the case where a handful of giant
   prompts fill the queue budget in request-count terms but not in
   token/compute terms.

5. **Combine prefix affinity with queue depth across replicas of the same
   model using a tie-margin, not a hard switch** (port sglang's
   `cache_switch_margin_tokens` idea, simpler than dynamo's decay): compute
   `uncached_tokens(i) = prompt_tokens - matched_prefix_tokens(i)` for each
   replica holding a cache hit for this prompt (track prefix via your own
   router-side radix/block-hash index fed by whichever cache-reuse signal
   llama.cpp exposes — `id_slot`/prompt cache reuse, or just track
   "last prompt routed to this engine" per slot if there's no official KV
   introspection). Pick the replica with the globally smallest
   `uncached_tokens`; if a second replica's `uncached_tokens` is within
   `cache_switch_margin_tokens` of the minimum, break the tie by current
   queue/load instead of raw cache depth — this is exactly sglang's
   `compare_candidate_seed`/`resolve_cache_candidates` logic and is the
   right amount of complexity for 2-3 GPU replica counts (dynamo's
   continuous decay is overkill below maybe 8+ replicas).

6. **Do not implement sticky sessions via per-request hashing alone for a
   small fleet** — a lightweight `SelectionProposal`-style primary+backup
   pair (sglang's session_aware.rs) is more robust than a hash ring at small
   N: hash rings shine at large N with frequent membership churn, but with
   2-3 replicas a simple sticky map (`session_id -> engine`, idle-evicted,
   with a backup engine computed at assignment time) avoids the
   rebalance-storm behavior of consistent hashing when a replica restarts.

7. **Metrics to expose/poll, concretely, per engine, from `/slots` +
   lightweight extensions if you can add them to llama.cpp**:
   - `busy_slots`, `total_slots` (admission + queue-depth denominator)
   - per-slot `n_prompt_tokens`, `prompt_id`/cache fingerprint if available
     (prefix affinity)
   - a monotonically increasing "tokens processed" and "busy time" counter
     pair, sampled on two successive polls, to derive a **throughput
     estimate** and from it an **estimated queue wait time** — this is
     sglang's single best idea (`estimated_prefill_queue_ms`,
     `engine_reported_load.rs:544-547`) and it's strictly better than a raw
     queue-length or token-count heuristic because it accounts for actual
     achieved throughput variance across GPUs (a 3090 vs a 4090 running the
     "same" model pool will have different effective rates). Prefer ranking
     candidates by this estimate when both have it, falling back to raw
     queue-length/token tuples when not (exactly `compare_prefill_load`'s
     `(Some,Some) => by estimate, _ => by raw tuple` pattern,
     `engine_ranking.rs:46-59`).

8. **Freshness and fallback discipline, end to end**: every one of the three
   systems studied treats "missing/stale telemetry" as a first-class state,
   never silently zero. Adopt the same rule everywhere in the LB: stale or
   absent `/slots` data must **never** be interpreted as "this engine is
   idle" (that's the single most dangerous failure mode — it would stampede
   all new traffic onto exactly the engine whose poller just died). Fall
   back to the last-known router-local in-flight counter, and alert/log
   (sampled, not every request) when the gate is "flying blind" on an
   engine — sglang does this with a sampled debug/warn log exactly for this
   condition (`policies/selection.rs:87-98` `QUEUE_GATE_BLIND_LOG_SAMPLE`).
