# Editable calibration runs

All endpoints require admin authentication. `POST` and `DELETE` require an
`Idempotency-Key`. A run is limited to one active run per node. The node agent
executes signed `calibration.run` and `calibration.cancel` commands over the
existing node command WebSocket channel.

## Start a run

`POST /admin/api/calibration-runs`

```json
{
  "node_id": "node-a",
  "accelerator_ids": ["node-a-gpu0", "node-a-gpu1"],
  "models": ["qwen-7b-q4", "llama-13b-q5"],
  "prompt_tokens": [128, 512, 2048],
  "output_tokens": 256,
  "slots": [1, 2, 4],
  "speckv": true,
  "kv_types": ["f16", "q8_0"],
  "draft": false,
  "budget_seconds": 1800,
  "apply": false
}
```

The accepted response is `202`:

```json
{"run_id":"cmd-a1b2c3"}
```

Accelerator IDs must belong to the node and must be unreserved or reserved for
LLM use. Mining and ComfyUI reservations are refused. Each model must be offered
by every chosen accelerator in `GET /admin/api/accelerators/{id}/models`.
Limits are eight models, sixteen prompt sizes, thirty-two slot values, and a
four-hour maximum budget. Empty `slots` asks quickcal to choose its sweep.

`apply: true` writes confirmed calibration records to the live placement file.
`apply: false` writes results to
`/var/lib/vram-governor/calibration-runs/<run_id>.json`.

## Read progress and history

`GET /admin/api/calibration-runs?node_id=node-a`

```json
{
  "active": {
    "run_id": "cmd-a1b2c3",
    "node_id": "node-a",
    "started_at": "2026-11-21T18:20:00Z",
    "trigger": "admin",
    "outcome": "running",
    "cards": ["node-a-gpu0"],
    "models": [
      {"model":"qwen-7b-q4","phase":"benchmark","progress":35,
       "live":{"concurrency":1,"tg":42.1,"pp":812.0,"device":"gpu0"},
       "curve":[{"concurrency":1,"tg":42.1,"pp":812.0}]}
    ]
  },
  "history": []
}
```

The `active` object is `null` when no run is active. `history` contains at most
fifty finished runs. Each run includes its original request in the `request`
field. `models` contains one row per model, including its
`phase`, integer `progress`, and optional live throughput and curve values.
These fields preserve the existing Calibration tab heartbeat shape; `run_id`
identifies the editable run.

## Cancel a run

`DELETE /admin/api/calibration-runs/<run_id>`

```http
Idempotency-Key: cancel-a1b2c3
```

Accepted response:

```json
{"run_id":"cmd-a1b2c3","state":"cancelling"}
```

## Node job file

The signed command is normalized by the node agent to this JSON job schema:

```json
{
  "run_id":"cmd-a1b2c3",
  "accelerator_ids":["node-a-gpu0"],
  "models":["qwen-7b-q4"],
  "prompt_tokens":[128,512],
  "output_tokens":256,
  "slots":[1,2,4],
  "speckv":true,
  "kv_types":["f16","q8_0"],
  "draft":false,
  "budget_seconds":1800,
  "apply":false
}
```

The controller closes admission for the whole node from POST until the run ends;
the existing calibration hold is node-wide. The node-side `vram-llama-calrun`
serializes runs with an OS file lock, waits within the budget until selected
routers report no processing slots from `/slots`, stops only configured
llama.cpp routers that use selected cards (including split routers), and
restarts them after success, failure, or termination. Its final
document is written beside the progress file:

```json
{"run_id":"cmd-a1b2c3","state":"succeeded","summary":[{"model":"qwen-7b-q4","phase":"done","progress":80}]}
```

Terminal states are `succeeded`, `failed`, and `cancelled`.
