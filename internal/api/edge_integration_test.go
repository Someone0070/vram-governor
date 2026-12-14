package api

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/edge"
	"vram-governor/internal/securedroutes"
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
)

type phaseCore struct {
	manager *workloads.Manager
	api     *Server
	http    *httptest.Server
}

func startPhaseCore(t *testing.T, backing *store.MemoryStore, backendURL, socket string, configure ...func(*workloads.Manager)) *phaseCore {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	manager := workloads.NewManager(logger, backing, 5*time.Second)
	manager.RegisterAdapter(workloads.NewHTTPAdapter("llamacpp", "llama", nil))
	for i := 0; i < 3; i++ {
		manager.RegisterTarget(workloads.Target{ID: fmt.Sprint("target-", i), Adapter: "llamacpp", Endpoint: backendURL, Models: []string{fmt.Sprint("m", i)}, ContextLimit: 4096, Slots: 1, CapacityVerified: true, Enabled: true})
	}
	cfg := &Config{}
	cfg.Auth.Credentials = []CredentialConfig{{ID: "test-principal", Token: "test-only-token", OwnerID: "test-owner", Plane: "api", Scopes: []string{"inference:submit"}, Adapters: []string{"llamacpp"}, DefaultQueuePolicy: "wait", MaxQueueWaitSeconds: 120}}
	api := NewServer(cfg, logger, backing, nil, nil)
	api.SetWorkloadManager(manager)
	for _, setup := range configure {
		setup(manager)
	}
	manager.Start(context.Background())
	var server *httptest.Server
	if socket != "" {
		_ = os.Remove(socket)
		listener, err := net.Listen("unix", socket)
		if err != nil {
			t.Fatal(err)
		}
		server = httptest.NewUnstartedServer(api.SocketHandler())
		server.Listener.Close()
		server.Listener = listener
		server.Start()
	} else {
		server = httptest.NewServer(api.Handler())
	}
	return &phaseCore{manager, api, server}
}
func (c *phaseCore) stop() {
	c.manager.BeginDrain()
	c.http.CloseClientConnections()
	c.manager.Close()
	c.http.Close()
	c.api.Close()
}

func phasePost(ctx context.Context, client *http.Client, url, body string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, "POST", url+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer test-only-token")
	req.Header.Set("Content-Type", "application/json")
	return client.Do(req)
}
func phaseBody(model, prompt string, stream bool) string {
	return fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}],"stream":%t,"governor":{"context_tokens":256,"max_wait_seconds":120}}`, model, prompt, stream)
}

func phaseEventually(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition did not become true")
}
func phaseRows(t *testing.T, s *store.MemoryStore) []*domain.Workload {
	t.Helper()
	rows, err := s.ListWorkloads(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return rows
}
func phaseText(raw string) string {
	var out strings.Builder
	for _, line := range strings.Split(raw, "\n") {
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		var event struct {
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if json.Unmarshal([]byte(strings.TrimSpace(strings.TrimPrefix(line, "data:"))), &event) == nil {
			for _, c := range event.Choices {
				out.WriteString(c.Delta.Content)
			}
		}
	}
	return out.String()
}
func phaseDelta(w http.ResponseWriter, text string) {
	b, _ := json.Marshal(map[string]any{"id": "test-completion", "object": "chat.completion.chunk", "choices": []any{map[string]any{"index": 0, "delta": map[string]any{"content": text}, "finish_reason": nil}}})
	_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
	w.(http.Flusher).Flush()
}

func TestPlainHTTPEdgeRejectsEncodedCloudProviderWritesBeforeCoreHandler(t *testing.T) {
	backing := store.NewMemoryStore()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := &Config{}
	cfg.Auth.OpenLANAPI = true
	cfg.Auth.AdminPrivateCIDRs = []string{"127.0.0.0/8"}
	api := NewServer(cfg, logger, backing, nil, nil)
	defer api.Close()
	var coreCalls atomic.Int32
	coreHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		coreCalls.Add(1)
		api.SocketHandler().ServeHTTP(w, r)
	})
	socket := filepath.Join(os.TempDir(), fmt.Sprintf("vg-edge-%x.sock", time.Now().UnixNano()))
	defer os.Remove(socket)
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	core := httptest.NewUnstartedServer(coreHandler)
	core.Listener.Close()
	core.Listener = listener
	core.Start()
	defer core.Close()
	proxy := edge.New(edge.Config{CoreSocketPath: socket, HTTPListenAddr: "127.0.0.1:8083", HTTPAllowedCIDRs: []string{"127.0.0.0/8"}})
	defer proxy.Close()
	public := httptest.NewServer(proxy.HTTPHandler())
	defer public.Close()
	client := public.Client()
	client.Timeout = 10 * time.Second

	// A real core response confirms that this edge is connected to the API router.
	read, err := client.Get(public.URL + "/api/v1/admin/cloud-providers")
	if err != nil {
		t.Fatal(err)
	}
	read.Body.Close()
	if read.StatusCode != http.StatusOK {
		t.Fatalf("core router health request status=%d", read.StatusCode)
	}
	coreCalls.Store(0)

	for _, tc := range []struct{ method, path string }{
		{http.MethodPut, "/api/v1/admin/cloud-providers/a%2Fb"},
		{http.MethodPut, "/api/v1/admin/cloud-providers/a%2fb"},
		{http.MethodPut, "/api/v1/admin/cloud-providers/a%5Cb"},
		{http.MethodPut, "/api/v1/admin/cloud-providers/a%5cb"},
		{http.MethodDelete, "/api/v1/admin/cloud-providers/a%2Fb"},
		{http.MethodPost, "/api/v1/admin/cloud-providers/a%2Fb/test"},
		{http.MethodPost, "/api/v1/admin/cloud-providers/a%2Fb/catalog"},
		{http.MethodPost, "/api/v1/admin/cloud-providers/a%2fb/grant"},
		{http.MethodPost, "/api/v1/admin/cloud%2Dproviders/%2E%2E/test"},
		{http.MethodPost, "/api/v1/admin/cloud%2dproviders/%2e%2e/test"},
		{http.MethodPost, "/api/v1/admin/cloud%2dproviders/%2e%2e/catalog"},
		{http.MethodPut, "/api/v1/admin/cloud%2Dproviders/%2E%2E"},
		{http.MethodDelete, "/api/v1/admin/cloud%2dproviders/%2e%2e"},
		{http.MethodPost, "/api/v1/admin/cloud%2Dproviders/%2E%2E/grant"},
		{http.MethodPost, "/api/v1/admin/cloud%2dproviders/%2e%2e/grant"},
		{http.MethodPost, "/admin/api/node-join-codes/%2D/%2E%2E/revoke"},
		{http.MethodPost, "/admin/api/node%2Djoin-codes/%2E%2E/revoke"},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			req, err := http.NewRequest(tc.method, public.URL+tc.path, strings.NewReader(`{"api_key":"must-not-reach-core"}`))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", "edge-regression")
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusUpgradeRequired {
				t.Fatalf("encoded path reached core API handler: status=%d", resp.StatusCode)
			}
			if calls := coreCalls.Load(); calls != 0 {
				t.Fatalf("core API handler ran %d times for rejected encoded path", calls)
			}
		})
	}
}

func TestEdgeProtectedMuxCoversCoreCredentialRoutes(t *testing.T) {
	backing := store.NewMemoryStore()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	api := NewServer(&Config{}, logger, backing, nil, nil)
	defer api.Close()
	for _, route := range securedroutes.CorePatterns() {
		fields := strings.Fields(route)
		method, path := http.MethodGet, fields[0]
		if len(fields) == 2 {
			method, path = fields[0], fields[1]
		}
		path = strings.ReplaceAll(path, "{id}", "provider")
		path = strings.ReplaceAll(path, "{code_hash}", "hash")
		r := httptest.NewRequest(method, "http://controller.example"+path, nil)
		_, corePattern := api.mux.Handler(r)
		if corePattern == "" {
			t.Fatalf("core router did not match credential route %q", route)
		}
		if !edge.IsPlainHTTPProtectedPath(r) {
			t.Errorf("edge protected mux did not match core route %q (core pattern %q)", route, corePattern)
		}
	}
}

func TestPhase4aCoreRestartQueuedAndStreaming(t *testing.T) {
	const answer = "alpha beta gamma delta "
	backing := store.NewMemoryStore()
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	initial := make(chan struct{}, 3)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Messages []struct{ Role, Content string }
			Stream   bool
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		prefix := ""
		reference := false
		for _, msg := range body.Messages {
			if msg.Role == "user" && msg.Content == "uninterrupted-reference" {
				reference = true
			}
			if msg.Role == "assistant" {
				prefix = msg.Content
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		rest := strings.TrimPrefix(answer, prefix)
		parts := strings.SplitAfter(rest, " ")
		for i, part := range parts {
			if part == "" {
				continue
			}
			phaseDelta(w, part)
			if prefix == "" && i == 1 && !reference {
				select {
				case initial <- struct{}{}:
				default:
				}
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
			}
		}
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer backend.Close()
	socket := filepath.Join(t.TempDir(), "core.sock")
	core := startPhaseCore(t, backing, backend.URL, socket)
	defer func() { core.stop() }()
	proxy := edge.New(edge.Config{CoreSocketPath: socket})
	defer proxy.Close()
	public := httptest.NewServer(proxy)
	defer public.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	referenceResponse, err := phasePost(ctx, backend.Client(), backend.URL, phaseBody("m0", "uninterrupted-reference", true))
	if err != nil {
		t.Fatal(err)
	}
	referenceBytes, err := io.ReadAll(referenceResponse.Body)
	referenceResponse.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	uninterrupted := phaseText(string(referenceBytes))
	if uninterrupted != answer {
		t.Fatalf("reference text=%q", uninterrupted)
	}
	results := make(chan error, 23)
	for i := 0; i < 3; i++ {
		go func(i int) {
			resp, err := phasePost(ctx, public.Client(), public.URL, phaseBody(fmt.Sprint("m", i), fmt.Sprint("stream-", i), true))
			if err != nil {
				results <- err
				return
			}
			raw, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err == nil && (resp.StatusCode != 200 || phaseText(string(raw)) != uninterrupted || !strings.Contains(string(raw), "[DONE]")) {
				err = fmt.Errorf("stream %d: status=%d text=%q raw=%s", i, resp.StatusCode, phaseText(string(raw)), raw)
			}
			results <- err
		}(i)
	}
	for i := 0; i < 3; i++ {
		select {
		case <-initial:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	for i := 0; i < 20; i++ {
		go func(i int) {
			resp, err := phasePost(ctx, public.Client(), public.URL, phaseBody(fmt.Sprint("m", i%3), fmt.Sprint("queued-", i), false))
			if err != nil {
				results <- err
				return
			}
			raw, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			var answerBody struct {
				Choices []struct{ Message struct{ Content string } }
			}
			_ = json.Unmarshal(raw, &answerBody)
			if err == nil && (resp.StatusCode != 200 || len(answerBody.Choices) != 1 || answerBody.Choices[0].Message.Content != answer) {
				err = fmt.Errorf("queued %d: %d %s", i, resp.StatusCode, raw)
			}
			results <- err
		}(i)
	}
	phaseEventually(t, func() bool {
		rows := phaseRows(t, backing)
		queued, running := 0, 0
		for _, w := range rows {
			switch w.Status {
			case domain.WorkloadQueued, domain.WorkloadWaiting:
				queued++
			case domain.WorkloadRunning:
				running++
			}
		}
		return queued == 20 && running == 3
	})
	core.stop()
	core = startPhaseCore(t, backing, backend.URL, socket)
	releaseOnce.Do(func() { close(release) })
	for i := 0; i < 23; i++ {
		select {
		case err := <-results:
			if err != nil {
				t.Error(err)
			}
		case <-ctx.Done():
			for _, row := range phaseRows(t, backing) {
				t.Logf("row=%s status=%s blocker=%s error=%s resume=%v", row.Request.ID, row.Status, row.Decision.Blocker, row.Error, row.ResumeDelivered != nil)
			}
			t.Fatal(ctx.Err())
		}
	}
	phaseEventually(t, func() bool {
		rows := phaseRows(t, backing)
		if len(rows) != 23 {
			return false
		}
		for _, w := range rows {
			if w.Status != domain.WorkloadSucceeded {
				return false
			}
		}
		return true
	})
	for _, w := range phaseRows(t, backing) {
		if w.Status == domain.WorkloadCancelled {
			t.Fatalf("cancelled %s", w.Request.ID)
		}
	}
}

func TestPhase4aClientDropNonStreamHeldOnce(t *testing.T) {
	var calls atomic.Int64
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		w.Header().Set("Content-Type", "text/event-stream")
		phaseDelta(w, "held answer")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer backend.Close()
	backing := store.NewMemoryStore()
	core := startPhaseCore(t, backing, backend.URL, "")
	defer core.stop()
	var seconds atomic.Int64
	base := time.Now()
	core.manager.SetInferenceClock(func() time.Time { return base.Add(time.Duration(seconds.Load()) * time.Second) })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	body := phaseBody("m0", "non-stream-drop", false)
	go func() {
		resp, _ := phasePost(ctx, core.http.Client(), core.http.URL, body)
		if resp != nil {
			resp.Body.Close()
		}
		close(done)
	}()
	<-started
	cancel()
	<-done
	phaseEventually(t, func() bool { n, _ := core.manager.HeldInferenceCount(context.Background()); return n == 1 })
	close(release)
	phaseEventually(t, func() bool {
		rows := phaseRows(t, backing)
		return len(rows) == 1 && rows[0].Status == domain.WorkloadSucceeded
	})
	seconds.Store(60)
	resp, err := phasePost(context.Background(), core.http.Client(), core.http.URL, body)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(raw), "held answer") || calls.Load() != 1 {
		t.Fatalf("held response: %d %s calls=%d", resp.StatusCode, raw, calls.Load())
	}
	resp, err = phasePost(context.Background(), core.http.Client(), core.http.URL, body)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || calls.Load() != 2 || len(phaseRows(t, backing)) != 2 {
		t.Fatalf("third send did not run anew: %d calls=%d", resp.StatusCode, calls.Load())
	}
}

func TestPhase4aClientDropStreamReattachesFullText(t *testing.T) {
	release := make(chan struct{})
	var calls atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		phaseDelta(w, "first ")
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		phaseDelta(w, "second")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer backend.Close()
	backing := store.NewMemoryStore()
	core := startPhaseCore(t, backing, backend.URL, "")
	defer core.stop()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	body := phaseBody("m0", "stream-drop", true)
	resp, err := phasePost(ctx, core.http.Client(), core.http.URL, body)
	if err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(resp.Body)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(line, "first ") {
			break
		}
	}
	resp.Body.Close()
	phaseEventually(t, func() bool { n, _ := core.manager.HeldInferenceCount(context.Background()); return n == 1 })
	response := make(chan string, 1)
	replayedPrefix := make(chan struct{})
	go func() {
		resp, err := phasePost(ctx, core.http.Client(), core.http.URL, body)
		if err != nil {
			response <- err.Error()
			return
		}
		reader := bufio.NewReader(resp.Body)
		var prefix strings.Builder
		for {
			line, readErr := reader.ReadString('\n')
			prefix.WriteString(line)
			if readErr != nil {
				response <- readErr.Error()
				resp.Body.Close()
				close(replayedPrefix)
				return
			}
			if strings.Contains(line, "first ") {
				break
			}
		}
		close(replayedPrefix)
		raw, _ := io.ReadAll(reader)
		resp.Body.Close()
		response <- prefix.String() + string(raw)
	}()
	select {
	case <-replayedPrefix:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if rows := phaseRows(t, backing); len(rows) != 1 || rows[0].Status != domain.WorkloadRunning {
		t.Fatalf("resend did not attach while running: %+v", rows)
	}
	close(release)
	raw := <-response
	if phaseText(raw) != "first second" || calls.Load() != 1 {
		t.Fatalf("reattached text=%q calls=%d raw=%s", phaseText(raw), calls.Load(), raw)
	}
}

func TestPhase4aTCPRejectsEdgeIdentity(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		phaseDelta(w, "ok")
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer backend.Close()
	backing := store.NewMemoryStore()
	core := startPhaseCore(t, backing, backend.URL, "")
	defer core.stop()
	req, _ := http.NewRequest("POST", core.http.URL+"/v1/chat/completions", strings.NewReader(phaseBody("m0", "tcp-spoof", false)))
	req.Header.Set("Authorization", "Bearer test-only-token")
	req.Header.Set("X-VRAM-Edge-Request", "spoofed")
	req.Header.Set("X-VRAM-Edge-Delivered", "not-base64")
	resp, err := core.http.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	rows := phaseRows(t, backing)
	if resp.StatusCode != 200 || len(rows) != 1 || rows[0].Request.EdgeRequestID != "" {
		t.Fatalf("TCP trusted edge headers: status=%d rows=%+v", resp.StatusCode, rows)
	}
}

func TestPhase4aToolCallInterruptionIsCounted(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "core.sock")
	backing := store.NewMemoryStore()
	calls := make(chan struct{}, 1)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"test-call\",\"type\":\"function\",\"function\":{\"name\":\"test_tool\",\"arguments\":\"{\"}}]}}]}\n\n")
		w.(http.Flusher).Flush()
		select {
		case calls <- struct{}{}:
		default:
		}
		<-r.Context().Done()
	}))
	defer backend.Close()
	core := startPhaseCore(t, backing, backend.URL, socket)
	defer func() { core.stop() }()
	proxy := edge.New(edge.Config{CoreSocketPath: socket})
	defer proxy.Close()
	public := httptest.NewServer(proxy)
	defer public.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	resp, err := phasePost(ctx, public.Client(), public.URL, phaseBody("m0", "tools", true))
	if err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(resp.Body)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(line, "tool_calls") {
			break
		}
	}
	<-calls
	core.stop()
	core = startPhaseCore(t, backing, backend.URL, socket)
	rest, _ := io.ReadAll(reader)
	resp.Body.Close()
	if !strings.Contains(string(rest), "edge_tool_resume_unsafe") || proxy.ToolInterruptions.Load() != 1 || core.api.toolResumeErrors.Load() != 1 {
		t.Fatalf("tool failure not clean and counted: %s edge=%d core=%d", rest, proxy.ToolInterruptions.Load(), core.api.toolResumeErrors.Load())
	}
}

// A request already inside the handler when the core starts draining must
// be handed back to the edge, not reported to the client as its own error.
func TestPhase4aSubmitDuringDrainIsRetryableForEdge(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		phaseDelta(w, "ok")
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer backend.Close()
	backing := store.NewMemoryStore()
	core := startPhaseCore(t, backing, backend.URL, "")
	defer core.stop()
	core.manager.BeginDrain()
	resp, err := phasePost(context.Background(), core.http.Client(), core.http.URL, phaseBody("m0", "late-arrival", false))
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("X-VRAM-Core-Draining") == "" {
		t.Fatalf("draining submit: status=%d draining=%q", resp.StatusCode, resp.Header.Get("X-VRAM-Core-Draining"))
	}
	if rows := phaseRows(t, backing); len(rows) != 0 {
		t.Fatalf("draining core stored work: %+v", rows)
	}
}

// Exercise the real edge/socket handoff while overcommit has parked a stream
// after output. The public response must remain open across the core restart.
func TestPhase4aEdgePoolPausedStreamRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var calls atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slots" {
			io.WriteString(w, "[]")
			return
		}
		if r.URL.Path == "/completion" {
			io.WriteString(w, "{}")
			return
		}
		var body struct {
			Messages []struct{ Role, Content string }
		}
		if json.NewDecoder(r.Body).Decode(&body) != nil || len(body.Messages) == 0 {
			return
		}
		if body.Messages[0].Content == "peer" {
			fmt.Fprint(w, "data: {\"prompt_progress\":{\"total\":99000,\"processed\":99000}}\n\n")
			for i := 0; i < 10; i++ {
				phaseDelta(w, "peer ")
			}
			<-r.Context().Done()
			return
		}
		calls.Add(1)
		if len(body.Messages) > 1 {
			last := body.Messages[len(body.Messages)-1]
			if last.Role != "assistant" || last.Content != "first " {
				t.Errorf("invalid resume prefill: %+v", body.Messages)
			}
			phaseDelta(w, "second")
			fmt.Fprint(w, "data: [DONE]\n\n")
			return
		}
		fmt.Fprint(w, "data: {\"prompt_progress\":{\"total\":1000,\"processed\":1000}}\n\n")
		phaseDelta(w, "first ")
		<-r.Context().Done()
	}))
	defer backend.Close()
	backing := store.NewMemoryStore()
	configure := func(m *workloads.Manager) {
		target := workloads.Target{ID: "target-0", Adapter: "llamacpp", Endpoint: backend.URL, AcceleratorID: "gpu", Models: []string{"m0"}, ContextLimit: 100000, Slots: 8, Enabled: true,
			RuntimeIdentity: "pool-runtime", ActiveRuntimeProfile: "pool", RuntimeProfiles: []workloads.RuntimeCapacityProfile{{ID: "pool", ContextLimit: 100000, Slots: 8}},
			CapabilityVersion: "v1", CapabilityRevision: domain.CapabilityContractVersion, ModelFingerprint: "fp",
			Capacity: domain.CapacityBudget{VRAMTotalBytes: 32 << 30, VRAMReserveBytes: 1 << 30, VRAMHardCapBytes: 32 << 30}, CapacityVerified: true, CapacitySource: "runtime:/slots",
			ModelPools: map[string]workloads.ModelPool{"m0": {PoolTokens: 100000, Slots: 8, MaxRequestTokens: 100000, DecodeTPS: 40}}}
		m.RegisterTarget(target)
		for _, current := range m.Targets() {
			if current.ID == target.ID {
				target = current
				break
			}
		}
		now := time.Now().UTC()
		_, err := m.SetModelCapacity(ctx, store.ModelCapacity{TargetID: target.ID, AcceleratorID: target.AcceleratorID, Model: "m0", ProfileID: "pool", ModelFingerprint: "fp", RuntimeIdentity: strings.Join([]string{target.ID, target.Adapter, target.RuntimeProtocol, target.CapabilityVersion, target.ModelFingerprint}, "|"), CapabilityVersion: "v1", CapabilityRevision: domain.CapabilityContractVersion, ModelBytes: 2 << 30, ProfileBytes: 1 << 30, VRAMReserveBytes: 1 << 30, RuntimeHardCapBytes: 32 << 30, VRAMTotalBytes: 32 << 30, CapacitySource: "runtime:test", Verified: true, ObservedAt: now, UpdatedAt: now})
		if err != nil {
			t.Fatal(err)
		}
	}
	socket := filepath.Join(t.TempDir(), "pool.sock")
	core := startPhaseCore(t, backing, backend.URL, socket, configure)
	defer func() { core.stop() }()
	proxy := edge.New(edge.Config{CoreSocketPath: socket})
	defer proxy.Close()
	public := httptest.NewServer(proxy)
	defer public.Close()
	body := func(prompt string) string {
		raw, _ := json.Marshal(map[string]any{"model": "m0", "messages": []map[string]string{{"role": "user", "content": prompt}}, "max_tokens": 60000, "stream": true, "governor": map[string]any{"context_tokens": 1000, "max_wait_seconds": 120}})
		return string(raw)
	}
	result := make(chan error, 1)
	go func() {
		resp, err := phasePost(ctx, public.Client(), public.URL, body("victim"))
		if err != nil {
			result <- err
			return
		}
		raw, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err == nil && (resp.StatusCode != 200 || phaseText(string(raw)) != "first second" || strings.Count(string(raw), "data: [DONE]") != 1) {
			err = fmt.Errorf("status=%d output=%s", resp.StatusCode, raw)
		}
		result <- err
	}()
	var victimID string
	phaseEventually(t, func() bool {
		for _, row := range phaseRows(t, backing) {
			if p, ok := core.manager.LiveProgress(row.Request.ID); ok && p.Tokens > 0 {
				victimID = row.Request.ID
				return true
			}
		}
		return false
	})
	peerCtx, stopPeer := context.WithCancel(ctx)
	defer stopPeer()
	peerDone := make(chan struct{})
	go func() {
		defer close(peerDone)
		resp, err := phasePost(peerCtx, public.Client(), public.URL, body("peer"))
		if err == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}()
	phaseEventually(t, func() bool {
		row, _ := backing.GetWorkload(ctx, victimID)
		return row != nil && (row.Status == domain.WorkloadWaiting || row.Status == domain.WorkloadQueued) && row.ResumeDelivered != nil
	})
	core.api.BeginDrain()
	// Match the production HTTP shutdown/forced socket-close sequence.
	shutdownCtx, done := context.WithTimeout(ctx, 50*time.Millisecond)
	_ = core.http.Config.Shutdown(shutdownCtx)
	done()
	_ = core.http.Config.Close()
	core.stop()
	stopPeer()
	<-peerDone
	for _, row := range phaseRows(t, backing) {
		if row.Status == domain.WorkloadCancelled || row.Status == domain.WorkloadFailed || row.Status == domain.WorkloadRejected || row.FinishedAt != nil || row.HeldUntil != nil || row.CancellationOwner != "" {
			t.Fatalf("shutdown terminalized edge workload: %+v", row)
		}
	}
	// The peer's client has left. Keep its recovery waiting for reattachment.
	core = startPhaseCore(t, backing, backend.URL, socket, configure)
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if calls.Load() != 2 {
		t.Fatalf("victim attempts=%d", calls.Load())
	}
}
