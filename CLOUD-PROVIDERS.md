# Runtime cloud providers (backend API)

Runtime providers use the existing `llm_scheduler: simple` llama chat queue.
A free eligible local route wins; otherwise an idle eligible cloud slot may
start immediately. `local_only` never uses cloud. Config-file routes keep their
existing behavior. The legacy scheduler does not dispatch runtime cloud routes.

Apply `migrations/0043_cloud_providers.sql` through the normal migration process.
Set `VRAM_SECRETS_KEY` to base64 of exactly 32 random bytes in the controller
environment. Keep this encryption key stable across restarts. Provider API keys
use AES-256-GCM with the provider id as additional authenticated data. Without
the env var, storing an API key returns:

```json
{"error":"VRAM_SECRETS_KEY is not configured on the controller"}
```

All endpoints below use the existing admin authentication and admin network
policy. Every PUT, POST and DELETE requires `Idempotency-Key`, following the
existing target-policy API. Keys are write-only; omitting `api_key` or sending
`""` keeps the existing key. Only its last four characters are returned.

## Create or replace provider configuration

`PUT /api/v1/admin/cloud-providers/coreweave`

```json
{
  "label":"CoreWeave",
  "base_url":"https://api.inference.wandb.ai/v1",
  "enabled":true,
  "slots":4,
  "api_key":"<paste-provider-key>",
  "daily_cap_usd":5,
  "models":[{
    "lb_model":"gemma-4-31b-it",
    "provider_model":"<id-from-provider-models-endpoint>",
    "input_usd_per_m":0.34,
    "cached_usd_per_m":0.085,
    "output_usd_per_m":0.68,
    "context_limit":131072
  }]
}
```

Prices above illustrate the format; they are not a provider price quotation.
USD inputs support up to six decimal places and convert exactly to integer
micro-USD internally (`1 USD = 1,000,000 micros`). Prices and daily cap must be
non-negative; slots must be 1..64. The base URL must use HTTPS, with no URL
credentials, query or fragment. Model aliases must be non-empty and unique;
provider model ids must be non-empty. `context_limit: 0` means unspecified.
The provider is hot-applied as target `cloud-coreweave`, adapter `llamacpp`,
without a node or accelerator. Updates affect new admissions; existing
executions retain their route and pricing snapshot.

Response: `{"provider": <provider status below>}`. Validation errors return
400 with `{"error":"..."}`. PUT replaces metadata, so send all configuration
fields when changing slots, models, prices or the daily cap.

Optional provider setting `pricing_source: {"openrouter_provider":"CoreWeave"}`
selects the public OpenRouter provider name used for automatic prices. This
defaults to `CoreWeave` when the base URL hostname is exactly
`api.inference.wandb.ai`. Other providers need an explicit source to fetch public
prices. Existing mappings and manually supplied prices remain supported.

Each entry in `models` also accepts:

| Field | Meaning |
| --- | --- |
| `openrouter_model` | Optional `author/slug` override for the public pricing lookup. |
| `price_source` | `manual` (default on PUT) or `openrouter`. |
| `price_at` | Timestamp of the last successful public price lookup; absent for a manual price with no lookup. |
| `price_locked` | If true, preserve these prices during automatic refresh. |
| `quantization` | Endpoint quantization, such as `fp4`; when set, only that variant is eligible for pricing. |
| `price_error` | Short diagnostic from a failed lookup; previous prices and `price_at` remain intact. |

To retain a manual price indefinitely, send `"price_locked":true`. An unlocked
mapping can receive automatic prices regardless of its current `price_source`.

`"auto_add_matched":true` on PUT adds catalog suggestions with confidence at
least `0.95`, one mapping per LB model, preserving mappings already supplied in
`models`. New mappings copy the catalog context limit, prices and diagnostics.
If no price is known, they retain zero defaults with source `manual` and no
`price_at`; inspect catalog diagnostics and supply manual prices as needed. If
there is no cached catalog for this base URL, the save fetches one with the supplied or
stored key. An unsaved preview is not retained, so a first save may fetch again.
Explicitly saving selected `models` remains available for every suggestion.

```json
{
  "label":"CoreWeave",
  "base_url":"https://api.inference.wandb.ai/v1",
  "enabled":true,
  "slots":4,
  "daily_cap_usd":5,
  "api_key":"<paste-provider-key>",
  "pricing_source":{"openrouter_provider":"CoreWeave"},
  "auto_add_matched":true,
  "models":[{
    "lb_model":"gemma-4-31b-it",
    "provider_model":"google/gemma-4-31b-it",
    "input_usd_per_m":0.34,
    "cached_usd_per_m":0.085,
    "output_usd_per_m":0.68,
    "context_limit":131072,
    "price_source":"manual",
    "price_locked":true,
    "openrouter_model":"google/gemma-4-31b-it",
    "quantization":"fp4"
  }]
}
```

## List and inspect

`GET /api/v1/admin/cloud-providers`

```json
{
  "providers":[{
    "id":"coreweave",
    "label":"CoreWeave",
    "base_url":"https://api.inference.wandb.ai/v1",
    "enabled":true,
    "slots":4,
    "models":[{
      "lb_model":"gemma-4-31b-it",
      "provider_model":"provider/gemma",
      "input_usd_per_m":0.34,
      "cached_usd_per_m":0.085,
      "output_usd_per_m":0.68,
      "context_limit":131072,
      "price_source":"openrouter",
      "price_at":"2026-11-18T12:00:00Z",
      "quantization":"fp4"
    }],
    "pricing_source":{"openrouter_provider":"CoreWeave"},
    "catalog_at":"2026-11-18T12:00:00Z",
    "daily_cap_usd":5,
    "key_last4":"abcd",
    "key_set_at":"2026-11-18T12:00:00Z",
    "created_at":"2026-11-18T12:00:00Z",
    "updated_at":"2026-11-18T12:00:00Z",
    "ready":true,
    "target_id":"cloud-coreweave",
    "today":{
      "day":"2026-11-18",
      "provider_id":"coreweave",
      "spent_micros":374,
      "granted_micros":1000000,
      "requests":1,
      "prompt_tokens":1000,
      "cached_tokens":400,
      "completion_tokens":200
    },
    "cap_micros":5000000,
    "reserved_micros":1020,
    "remaining_micros":5998606
  }]
}
```

`GET /api/v1/admin/cloud-providers/coreweave` returns the same status under
`provider`. A provider without a usable stored key is `ready:false` and includes
`not_ready_reason`. Readiness describes credentials/configuration; cap exhaustion
and backoff may still block admission. Runtime providers also appear individually
in `GET /admin/api/integrations` under their `cloud-<id>` integration ids.

## Test connectivity and list model ids

`POST /api/v1/admin/cloud-providers/coreweave/test`

```json
{"api_key":"<optional-unsaved-key>"}
```

Send `{}` (or an empty body) to use the stored key. A new provider can also be
tested by sending both `api_key` and `base_url`. Calls `GET <base_url>/models` with Bearer authentication,
with a 10-second timeout and no redirects. The supplied key is never saved.

```json
{"models":["provider/gemma"],"http_status":200,"latency_ms":145}
```

Provider failures still return diagnostic JSON, for example
`{"models":[],"http_status":401,"latency_ms":80,"error":"provider returned an unsuccessful status"}`.
Transport failures use `http_status:0`. Provider error bodies are not exposed.

## Discover catalog, suggestions and prices

`POST /api/v1/admin/cloud-providers/coreweave/catalog`

```json
{
  "api_key":"<optional-unsaved-key>",
  "base_url":"https://api.inference.wandb.ai/v1"
}
```

Send `{}` (or an empty body) to use stored settings. A new provider id can be
previewed with both a typed `api_key` and `base_url`, just like `/test`. The URL
uses the same HTTPS validation, Bearer authentication, 10-second timeout and
no-redirect rule. The key is never saved or included in audit details. Catalog
failures return a sanitized error with HTTP 400; missing saved settings return
404 when no complete unsaved URL/key pair is supplied.

```json
{
  "models":[{
    "provider_model":"google/gemma-4-31b-it",
    "context_length":131072,
    "suggested_lb_model":"gemma-4-31b-it",
    "confidence":1,
    "input_usd_per_m":0.34,
    "cached_usd_per_m":0.085,
    "output_usd_per_m":0.68,
    "quantization":"fp4",
    "price_source":"openrouter",
    "price_at":"2026-11-18T12:00:00Z"
  }],
  "lb_models":["gemma-4-26b-a4b-it","gemma-4-31b-it","glm-ocr","qwen3.8-27b-q5_k_m"]
}
```

`context_length` prefers the provider's `context_length`, then `context_window`,
then `max_model_len`. Original `context_window`, `max_model_len` and `pricing`
metadata are retained when present. A missing context length can be filled by the
public pricing endpoint. Unmatched models have confidence `0` and omit
`suggested_lb_model`. Missing prices are zero with an empty `price_source`; an
attempted lookup also includes `price_error`. A zero price without a source does
not establish that a model is free. Optional empty diagnostics are omitted.

The LB inventory is the union of `Models` aliases and `ModelPools` keys on every
non-cloud `llamacpp` target, including disabled/disconnected targets. Matching
ignores case, an organization prefix, common separators and trailing
quantization suffixes (`q4_0`, `q5_k_m`, `fp8`, `fp4`, `bf16`, `awq`, `gguf`).
Normalized equality scores `1`; token matching treats `it` as `instruct` and
requires equal family, version and size tokens. Suggestions below `0.8` are
omitted. Different sizes, including dense versus active MoE sizes, never match.

For a saved provider, this endpoint saves only `catalog` and `catalog_at` in the
existing provider JSON cache. It does not change active mappings, prices, keys,
configuration timestamps or running routes. Unsaved providers store nothing.
GET responses may include the cached `catalog` using the same entry shape and
`catalog_base_url`, the origin of that cache. Changing the base URL invalidates
an old cache; previewing a different URL cannot auto-add its models to the old URL.

Public prices come from
`GET https://openrouter.ai/api/v1/models/{author}/{slug}/endpoints`, with no
credentials, redirects or provider error-body echo. Set
`VRAM_OPENROUTER_PRICING_URL` to replace the models URL prefix (tests use local
`httptest` servers). Endpoint selection requires matching `provider_name` and
available status, honors an existing quantization, and breaks variant ties by
`tag`. Decimal USD/token strings are multiplied by one million with exact
integer/rational conversion into micro-USD per million tokens. Unrepresentable,
negative or malformed prices fail the lookup. If `input_cache_read` is absent,
the prompt price is used for cached tokens.

An `org/model` provider id is lowercased for the lookup; otherwise the matched LB
name supplies a slug (without its quantization suffix) and a known family author
(`google`, `qwen`, `meta-llama`, `z-ai`, `deepseek`, `mistralai`). Decimal version
numbers are retained. Set `openrouter_model` for aliases the derivation cannot
resolve. Failed lookups keep last known prices and set a short `price_error`.

A controller background loop refreshes enabled providers roughly every six
hours, staggered by up to five minutes per provider and polled once per minute.
It makes one `/models` request per provider plus public lookups for its distinct
model/quantization pairs. It updates unlocked active prices and hot-applies
routes; requests already admitted retain their pricing snapshot. Disabled
providers are skipped, failed fetches wait until the next interval, and shutdown
cancels outstanding requests. No discovery/pricing HTTP requests run in the
scheduler. All new fields live in `cloud_providers.body`; no new migration is
needed.

## Grant today's extra budget

`POST /api/v1/admin/cloud-providers/coreweave/grant`

```json
{"usd":1}
```

Requires `0 < usd <= 100`. Returns `{"today": <spend object above>}` with
the incremented `granted_micros`, and wakes the queue. Grants expire at the
next UTC date boundary. A zero daily cap keeps the route off, even with grants.

## Delete (disable and remove route)

`DELETE /api/v1/admin/cloud-providers/coreweave`

```json
{"id":"coreweave","enabled":false}
```

The disabled provider remains inspectable, retaining its encrypted key and spend
history. PUT with `enabled:true` re-enables it. Unknown provider ids return 404.

## Execution and accounting

Cloud chat uses `<base_url>/chat/completions`. The request model is mapped to
`provider_model`; only supported OpenAI chat fields are forwarded, excluding
llama slot/cache/sampler controls and OpenRouter's `provider`. Streaming always
requests usage. With no output limit, cloud requests reserve and send 1024 output
tokens. The prompt estimate uses the queue's existing token estimate.

Admission reserves estimated uncached input plus maximum output cost. The gate
is today's spend plus all open reservations plus the estimate, compared with cap
plus today's grants. Reservations are controller-local; durable spend increments
are atomic in PostgreSQL. Actual spend is recorded on the UTC settlement date,
using final usage and rounding upward once:

`(prompt - cached) * input_price + cached * cached_price + completion * output_price`

When several runtime cloud routes serve the requested LB model, admission ranks
currently eligible routes by estimated uncached prompt plus output cost in
micro-USD, using that request's estimates and output limit (1024 by default).
The cheapest route with a free slot, fitting context, remaining budget and no
backoff wins. Ties use fewer requests in flight, then target id. Eligible local
routes remain ahead of every cloud route regardless of price.

Workload `plan` and `execution.performance` expose `cloud_provider_id`,
`provider_model`, and `actual_cost_micros`; performance also exposes
`cached_tokens` for local and cloud requests. Plans include
`estimated_cost_micros`. Content-free trace records carry the actual cost,
provider/model ids, and cached tokens too.

Transient 429, 5xx and transport failures before client output requeue the
request. Provider backoff starts at 30 seconds and doubles to 5 minutes, resetting
after success. Each workload gets at most two cloud attempts. Other 4xx failures
and failures after output starts terminate as on the existing local path.

## Files changed for catalog, pricing and routing

- `internal/domain/cloud.go`
- `internal/cloudproviders/service.go`, `internal/cloudproviders/catalog.go`
- `internal/cloudproviders/matching.go`, `internal/cloudproviders/pricing.go`, `internal/cloudproviders/copy.go`
- `internal/cloudproviders/catalog_test.go`
- `internal/api/cloud_providers.go`, `internal/api/server.go`, `internal/api/cloud_catalog_test.go`
- `internal/store/cloud_providers.go`, `internal/store/cloud_providers_test.go`, `internal/store/postgres_cloud_providers_test.go`
- `internal/workloads/cloud_providers.go`, `internal/workloads/simple_llm_scheduler.go`, `internal/workloads/cloud_pricing_test.go`
- `CLOUD-PROVIDERS.md`
