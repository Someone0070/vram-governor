# Fluid LB Phase 4a

The public edge owns TLS and client connections. The controller continues to serve its TCP listener and adds a private Unix listener. Only that Unix listener trusts edge replay headers. The edge does not inspect credentials or log request headers or bodies.

## Optional plaintext LAN listener

The edge can additionally listen on plain HTTP port **8083** for tokenless API clients on a trusted LAN. Configure `http_listen_addr` with a specific local interface IP (for example, `192.168.1.10:8083`) and set `http_allowed_cidrs` to the exact client subnets permitted to connect. The listener rejects peers outside those CIDRs even when routing or port forwarding makes the port reachable elsewhere. Do not bind it to `0.0.0.0`.

For non-GET/HEAD/OPTIONS requests, the listener checks that `Host` names its configured IP or one of `http_allowed_hosts`, and rejects a supplied `Origin` that does not match the request host. Clients that omit `Origin`, such as curl and SDKs, can still use it. This guard limits browser-driven cross-site requests and DNS rebinding.

Use this listener only for tokenless LAN API requests. Any client sending a bearer token, including node enrollment and scoped credentials, must use HTTPS on `:8443`, because bearer tokens would otherwise travel in cleartext. Browser login sessions also remain on HTTPS: production session cookies are Secure and are not sent over this listener. The HTTP and HTTPS listeners share the same proxy instance and request limits; this does not make the plaintext listener suitable for credentialed API traffic.

Enable it in `edge.yaml` (replace the example interface and subnet with the actual LAN values):

```yaml
http_listen_addr: "192.168.1.10:8083"
http_allowed_cidrs:
  - "192.168.1.0/24"
# Optional DNS names accepted by the HTTP Host guard:
http_allowed_hosts: []
```

If port 8083 cannot bind, the edge logs the failure and continues serving HTTPS on `:8443`.

Inference carries a random per-request edge identity. Reconnection reuses that identity and complete SSE events already delivered to the client. The core attaches to its live journal or requeues after restart and uses assistant prefill. Partial tool calls after a restart return `edge_tool_resume_unsafe`; both the edge and the core count that error.

Disconnected inference continues. The principal, endpoint, and original body bytes identify a held answer; a retry claims it once. Another identical request then starts new work. Explicit DELETE/cancel behavior remains, and OpenAI requests can use `{"governor":{"cancel":"<workload-id>"}}` or `{"governor":{"cancel":true,"workload_id":"<workload-id>"}}`. The response header `X-VRAM-Workload-ID` supplies that ID. A cancellation must belong to the same authenticated principal.

Admin callers on the configured admin network can read `GET /api/admin/inference/held`, returning `held_count` and `tool_resume_errors`.

## Cut-over

The first move to the edge needs a one-time drain of connections established directly with the old controller. An existing TCP connection cannot be transferred to another process. Subsequent controller deployments leave the edge running and do not require an empty queue.

1. Build the Linux binaries into a staging directory. Use the same tested source for both:

   ```sh
   go build -buildvcs=false -o /path/to/staged/vram-governor-controller ./cmd/controller
   go build -buildvcs=false -o /path/to/staged/vram-governor-edge ./cmd/edge
   ```

2. Install `migrations/0025_edge_inference_retention.sql` in `/usr/local/share/vram-governor/migrations/`. Preserve the separately supplied 0024 migration and the normal migration order. Apply 0025 with the existing migration account/configuration:

   ```sh
   sudo -u vram-governor /usr/local/libexec/vram-governor/apply-migrations.sh --only 0025_edge_inference_retention.sql
   ```

3. Set these top-level keys in `/etc/vram-governor/controller.yaml`:

   ```yaml
   listen_addr: "127.0.0.1:8444"
   core_socket_path: /var/lib/vram-governor/core.sock
   hold_unattached_seconds: 120
   held_answer_ttl: 24h
   ```

   Keep the controller's existing TLS settings when production validation requires them. The Unix listener itself uses filesystem permissions rather than TLS.

4. Copy `deploy/controller/edge.example.yaml` to `/etc/vram-governor/edge.yaml`. Replace the placeholder certificate/key paths with the existing public TLS paths, readable by `vram-governor`. Set `listen_addr: ":8443"` and the same `core_socket_path`. Install `deploy/controller/vram-governor-edge.service` in `/etc/systemd/system/`.

5. Once the old direct connections have drained, stop the old core, install both staged binaries, and validate/start the new core:

   ```sh
   sudo systemctl stop vram-governor-controller
   sudo install -m 0755 /path/to/staged/vram-governor-controller /usr/local/bin/vram-governor-controller
   sudo install -m 0755 /path/to/staged/vram-governor-edge /usr/local/bin/vram-governor-edge
   sudo -u vram-governor /usr/local/libexec/vram-governor/validate-controller.sh /etc/vram-governor/controller.yaml /etc/vram-governor/controller.env
   sudo systemctl daemon-reload
   sudo systemctl start vram-governor-controller
   sudo test -S /var/lib/vram-governor/core.sock
   sudo stat -c '%a %G' /var/lib/vram-governor/core.sock
   ```

   The socket should report `660 vram-governor`.

6. Start the edge on the original public port:

   ```sh
   sudo systemctl enable --now vram-governor-edge
   sudo systemctl status vram-governor-controller vram-governor-edge
   ```

   Clients and node agents keep their existing public URL and credentials on :8443. The core TCP listener is now loopback-only on :8444. Leave the edge running during later core restarts. The core drains for at most 10 seconds, then has a 4-second worker shutdown budget within the existing 15-second systemd stop limit. A process-wide 14-second deadline also bounds hung transport or worker cleanup.

## Validation

No migration was executed against a production database, and no service was deployed by this task.

## File:line change index

| File:line | Change |
| --- | --- |
| [cmd/edge/main.go:10](main.go#L10) | TLS edge binary entry point |
| [internal/edge/config.go:9](../../internal/edge/config.go#L9) | YAML TLS and optional LAN HTTP listener, CIDR/Host allowlists, socket and hold limits |
| [internal/edge/proxy.go:67](../../internal/edge/proxy.go#L67) | Request replay, retry backoff, SSE delivery tracking and websocket forwarding |
| [cmd/controller/main.go:382](../../cmd/controller/main.go#L382) | Separate signal handling from backend lifetime and bound worker shutdown |
| [cmd/controller/core_listener.go:16](../../cmd/controller/core_listener.go#L16) | Unix socket permissions, safe stale socket handling and draining HTTP shutdown |
| [internal/api/config.go:22](../../internal/api/config.go#L22) | Core socket path, unattached window and held-answer TTL configuration |
| [internal/api/auth.go:307](../../internal/api/auth.go#L307) | Production TLS enforcement accepts only the private socket transport |
| [internal/api/server.go:135](../../internal/api/server.go#L135) | Register admin counts, configure retention and wrap TCP header trust |
| [internal/api/edge.go:25](../../internal/api/edge.go#L25) | Socket-only trust, original client address, drain marker, errors and admin counts |
| [internal/api/workloads_http.go:472](../../internal/api/workloads_http.go#L472) | Authenticate replay, hash original body bytes, retain dropped work and support explicit governor cancel |
| [internal/workloads/inference.go:19](../../internal/workloads/inference.go#L19) | Idempotent submit, one-time held claims, stream journals, expiry and retention fences |
| [internal/workloads/manager.go:951](../../internal/workloads/manager.go#L951) | Preserve terminal cleanup fences, recover edge jobs and prefill resumed streams |
| [internal/domain/workload.go:111](../../internal/domain/workload.go#L111) | Persist replay identity, aliases, fingerprint, answer retention and revision fences |
| [internal/domain/edge.go:6](../../internal/domain/edge.go#L6) | Shared base64-JSON SSE delivery protocol |
| [internal/store/inference.go:11](../../internal/store/inference.go#L11) | Indexed PostgreSQL lookups, retention scans and atomic memory-store equivalents |
| [internal/store/memory.go:774](../../internal/store/memory.go#L774) | Clone retained outputs and delivery metadata without sharing mutable buffers |
| [migrations/0025_edge_inference_retention.sql:1](../../migrations/0025_edge_inference_retention.sql#L1) | Add identity, alias, fingerprint, expiry and unattached indexes; leave 0024 untouched |
| [deploy/controller/vram-governor-edge.service:1](../../deploy/controller/vram-governor-edge.service#L1) | Independent hardened edge service with vram-governor user/group |
| [deploy/controller/edge.example.yaml:1](../../deploy/controller/edge.example.yaml#L1) | Public :8443 and private socket example using placeholder TLS paths |
| [internal/api/edge_integration_test.go:129](../../internal/api/edge_integration_test.go#L129) | 20 queued + 3 streaming restart, 60-second resend, full stream reattach, TCP trust and counted tool error |
| [internal/api/edge_security_test.go:18](../../internal/api/edge_security_test.go#L18) | Production transport trust, metadata spoofing, draining, governor cancel and admin counts |
| [internal/workloads/inference_test.go:14](../../internal/workloads/inference_test.go#L14) | Unattached expiry, concurrent claims, TTL clearing and terminal retention races |
| [internal/workloads/inference_resume_test.go:12](../../internal/workloads/inference_resume_test.go#L12) | Chat/completion/Responses prefill, retry aliases and held Responses output |
| [internal/edge/proxy_test.go:33](../../internal/edge/proxy_test.go#L33) | Five-second downtime, draining retry, websocket forwarding, event boundaries and ten-second heartbeat |
| [cmd/controller/core_listener_test.go:24](../../cmd/controller/core_listener_test.go#L24) | Socket lifecycle and graceful stop of an in-flight backend stream |
| [internal/api/workloads_http_test.go:1248](../../internal/api/workloads_http_test.go#L1248) | Disconnect retains generation; explicit cancellation still stops and releases it |
| [internal/api/openai_queue_wait_test.go:203](../../internal/api/openai_queue_wait_test.go#L203) | Queued disconnect expects retention while wait timeout still cancels |
| [internal/api/native_checkpoint_e2e_test.go:1136](../../internal/api/native_checkpoint_e2e_test.go#L1136) | Preserve signed cancellation coverage by using explicit cancellation |
| [cmd/edge/GATES.md:1](GATES.md#L1) | Acceptance ledger and verification evidence |
