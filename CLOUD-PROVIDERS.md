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
      "context_limit":131072
    }],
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

Send `{}` (or an empty body) to use the stored key. The provider configuration
must already exist. Calls `GET <base_url>/models` with Bearer authentication,
with a 10-second timeout and no redirects. The supplied key is never saved.

```json
{"models":["provider/gemma"],"http_status":200,"latency_ms":145}
```

Provider failures still return diagnostic JSON, for example
`{"models":[],"http_status":401,"latency_ms":80,"error":"provider returned an unsuccessful status"}`.
Transport failures use `http_status:0`. Provider error bodies are not exposed.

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

Workload `plan` and `execution.performance` expose `cloud_provider_id`,
`provider_model`, and `actual_cost_micros`; performance also exposes
`cached_tokens` for local and cloud requests. Plans include
`estimated_cost_micros`. Content-free trace records carry the actual cost,
provider/model ids, and cached tokens too.

Transient 429, 5xx and transport failures before client output requeue the
request. Provider backoff starts at 30 seconds and doubles to 5 minutes, resetting
after success. Each workload gets at most two cloud attempts. Other 4xx failures
and failures after output starts terminate as on the existing local path.

## Files changed

- `migrations/0043_cloud_providers.sql`
- `internal/domain/cloud.go`, `internal/domain/workload.go`
- `internal/store/cloud_providers.go`, `internal/store/memory.go`, `internal/store/store.go`
- `internal/store/cloud_providers_test.go`, `internal/store/postgres_cloud_providers_test.go`
- `internal/cloudproviders/service.go`, `internal/cloudproviders/service_test.go`
- `internal/api/cloud_providers.go`, `internal/api/cloud_providers_test.go`, `internal/api/server.go`, `internal/api/admin.go`
- `internal/workloads/cloud_providers.go`, `internal/workloads/cloud_providers_test.go`
- `internal/workloads/adapter.go`, `internal/workloads/adapters.go`, `internal/workloads/manager.go`
- `internal/workloads/simple_llm_scheduler.go`, `internal/workloads/upstream_stream.go`
- `internal/workloads/prompt_cache.go`, `internal/workloads/stall_watchdog.go`
- `internal/trace/trace.go`
- `CLOUD-PROVIDERS.md`
