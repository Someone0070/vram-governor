# Per accelerator model allowlists

Admins can restrict an accelerator to selected llama.cpp models. An empty list
means the accelerator may serve any model. The per-accelerator response includes
`offered`, the sorted union of models on enabled llama.cpp targets that use the
GPU as their primary or companion accelerator.

## Read one accelerator

`GET /admin/api/accelerators/{id}/models`

```json
{
  "accelerator_id": "node-gpu0",
  "models": ["qwen3.8-27b-q5_k_m"],
  "offered": ["llama-3.1-8b-q4_k_m", "qwen3.8-27b-q5_k_m"],
  "set_by": "admin@example.com",
  "set_at": "2026-11-19T12:30:00Z"
}
```

An accelerator with no saved row returns `models: []`, blank `set_by` and a
zero `set_at` timestamp. Unknown accelerator IDs return 404.

## Update one accelerator

`PUT /admin/api/accelerators/{id}/models`

Requires admin authentication, the session CSRF header, and an
`Idempotency-Key` header.

```http
PUT /admin/api/accelerators/node-gpu0/models
Idempotency-Key: model-policy-2026-11-19-01
Content-Type: application/json
```

```json
{"models":["qwen3.8-27b-q5_k_m","llama-3.1-8b-q4_k_m"]}
```

Send `{"models":[]}` to clear the restriction. At most 64 unique, non-empty
model names are accepted; each name may be at most 200 characters. Replaying an
idempotency key with the same accelerator, model list and admin returns the
original saved row.

## Read all configured accelerators

`GET /admin/api/accelerator-models`

```json
[
  {
    "accelerator_id": "node-gpu0",
    "models": ["qwen3.8-27b-q5_k_m"],
    "set_by": "admin@example.com",
    "set_at": "2026-11-19T12:30:00Z"
  }
]
```

## Files changed

- `migrations/0044_accelerator_models.sql`
- `internal/store/accelerator_models.go`
- `internal/store/accelerator_models_test.go`
- `internal/store/inference.go` (retention predicate required by the store test)
- `internal/store/memory.go`
- `internal/api/accelerator_models.go`
- `internal/api/accelerator_models_test.go`
- `internal/api/http.go`

Scheduler enforcement still needs to be added in `internal/workloads/`; writes
to that directory were rejected by the current workspace filesystem, so the
allowlists are not yet applied to placement decisions.
