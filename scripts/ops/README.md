# Operations scripts (as deployed)

Copies of the scripts that run on the production hosts. They read credentials from
files on the host (never committed) and contain no secrets.

| Script | Host | Purpose |
|---|---|---|
| `lb-deploy.sh <bundle>` | LB | Controller deploy: optional `pre.sh`, `NNNN_*.sql` migrations (as role `vram-governor`), binary swap, health check, rollback. Waits for an empty queue unless the bundle has `no-queue-gate`. |
| `ct200-agent-deploy.sh <bundle>` | CT200 | Node agent swap once no llama router is loading or has a busy slot (seen twice, 30 s apart); rolls back if the agent does not stay up. |
| `agent-swap-780m.sh` | 780m | Same, for the 780m llama server on :8095. |
| `wl.py` | LB | Queue summary (`Counter` of type/status/model) read from PostgreSQL; used by the deploy gate and watchdog. |
| `plannerlive.py` + `stallq.sql` | LB | Keeps the planner live (throughput); switches it off only on a real controller OOM kill; logs queue/RSS; heap profile above 1.2 GB. |
| `gemma3.py` | LB | Stopgap from before the measured planner: starts a 3-card gemma instance when only gemma is queued. Superseded by the planner; kept for reference. |

Host-side GPU PID map for containers: `scripts/host/vram-gpu-pids-export.py`.
