package edge

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	pathpkg "path"
	"strings"
	"sync/atomic"
	"time"

	"vram-governor/internal/securedroutes"
)

const RequestHeader = "X-VRAM-Edge-Request"
const DeliveredHeader = "X-VRAM-Edge-Delivered"
const DrainingHeader = "X-VRAM-Core-Draining"
const SchemeHeader = "X-VRAM-Edge-Scheme"

type listenerSchemeKey struct{}

// Proxy keeps public connections independent of the core's lifetime.
type Proxy struct {
	cfg               Config
	transport         *http.Transport
	active            atomic.Int64
	ToolInterruptions atomic.Uint64
}

func New(c Config) *Proxy {
	c.Defaults()
	p := &Proxy{cfg: c}
	p.transport = &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", c.CoreSocketPath)
		},
		DisableCompression: true,
	}
	return p
}

func (p *Proxy) Close() { p.transport.CloseIdleConnections() }

func inference(r *http.Request) bool {
	if r.Method != http.MethodPost {
		return false
	}
	switch r.URL.Path {
	case "/v1/chat/completions", "/v1/completions", "/v1/responses", "/v1/embeddings":
		return true
	}
	return false
}

func synchronousJob(r *http.Request) bool {
	if r.Method != http.MethodPost {
		return false
	}
	switch r.URL.Path {
	case "/v1/audio/speech", "/v1/audio/transcriptions", "/v1/audio/translations", "/v1/ocr":
		return true
	}
	return false
}

func stripEdge(h http.Header) {
	for k := range h {
		if strings.HasPrefix(strings.ToLower(k), "x-vram-edge-") {
			delete(h, k)
		}
	}
	// net/http removes headers named by Connection before forwarding. Do not
	// let an untrusted Connection token nominate the edge's trusted metadata.
	for _, key := range []string{"Connection", "Proxy-Connection"} {
		var keep []string
		for _, value := range h.Values(key) {
			for _, token := range strings.Split(value, ",") {
				token = strings.TrimSpace(token)
				if token != "" && !strings.HasPrefix(strings.ToLower(token), "x-vram-edge-") {
					keep = append(keep, token)
				}
			}
		}
		h.Del(key)
		if len(keep) > 0 {
			h.Set(key, strings.Join(keep, ", "))
		}
	}
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Public callers cannot choose trusted replay identity.
	stripEdge(r.Header)
	if scheme, _ := r.Context().Value(listenerSchemeKey{}).(string); scheme != "" {
		r.Header.Set(SchemeHeader, scheme)
	}
	r.Header.Set("X-VRAM-Edge-Remote", r.RemoteAddr)
	if synchronousJob(r) {
		p.serveJob(w, r)
		return
	}
	if !inference(r) {
		proxy := &httputil.ReverseProxy{
			ErrorLog: log.New(io.Discard, "", 0),
			Rewrite: func(pr *httputil.ProxyRequest) {
				pr.SetURL(&url.URL{Scheme: "http", Host: "core"})
				// SetURL also changes the outbound Host header. The controller
				// uses the public authority for same-origin websocket checks and
				// for URLs in image responses.
				pr.Out.Host = pr.In.Host
				pr.Out.Header.Set(SchemeHeader, r.Header.Get(SchemeHeader))
				pr.Out.Header.Set("X-VRAM-Edge-Remote", r.Header.Get("X-VRAM-Edge-Remote"))
			},
			Transport:     roundTripperFunc(p.forward),
			FlushInterval: -1,
			ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
				if r.Context().Err() == nil {
					http.Error(w, "core proxy failed", http.StatusBadGateway)
				}
			},
		}
		proxy.ServeHTTP(w, r)
		return
	}
	if p.active.Add(1) > int64(p.cfg.MaxHeldRequests) {
		p.active.Add(-1)
		http.Error(w, "edge hold limit reached", http.StatusServiceUnavailable)
		return
	}
	defer p.active.Add(-1)
	body, err := io.ReadAll(io.LimitReader(r.Body, p.cfg.MaxBodyBytes+1))
	if err != nil || int64(len(body)) > p.cfg.MaxBodyBytes {
		http.Error(w, "request body exceeds edge limit", http.StatusRequestEntityTooLarge)
		return
	}
	var id [16]byte
	if _, err = rand.Read(id[:]); err != nil {
		http.Error(w, "request identity unavailable", 500)
		return
	}
	r.Header.Set(RequestHeader, hex.EncodeToString(id[:]))
	var envelope struct {
		Stream bool `json:"stream"`
	}
	_ = json.Unmarshal(body, &envelope)
	stream := envelope.Stream && r.URL.Path != "/v1/embeddings"
	delivered := struct {
		Events []json.RawMessage `json:"events,omitempty"`
	}{}
	started := false
	comment := func() {
		if !stream {
			return
		}
		if !started {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache")
			w.Header().Set("X-Accel-Buffering", "no")
			w.WriteHeader(200)
			started = true
		}
		_, _ = io.WriteString(w, ": core restarting\n\n")
		_ = http.NewResponseController(w).Flush()
	}
	heartbeat := time.NewTicker(10 * time.Second)
	defer heartbeat.Stop()
	delay := 100 * time.Millisecond
	for r.Context().Err() == nil {
		req := r.Clone(r.Context())
		req.URL.Scheme = "http"
		req.URL.Host = "core"
		req.RequestURI = ""
		req.Body = io.NopCloser(bytes.NewReader(body))
		req.ContentLength = int64(len(body))
		req.Header = r.Header.Clone()
		if len(delivered.Events) > 0 {
			b, _ := json.Marshal(delivered)
			req.Header.Set(DeliveredHeader, base64.StdEncoding.EncodeToString(b))
		}
		type result struct {
			resp *http.Response
			err  error
		}
		ready := make(chan result, 1)
		go func() { resp, err := p.transport.RoundTrip(req); ready <- result{resp, err} }()
		var res result
	wait:
		for {
			select {
			case res = <-ready:
				break wait
			case <-heartbeat.C:
				comment()
			case <-r.Context().Done():
				go func() {
					v := <-ready
					if v.resp != nil {
						v.resp.Body.Close()
					}
				}()
				return
			}
		}
		if res.err != nil || res.resp.StatusCode == 503 && res.resp.Header.Get(DrainingHeader) != "" {
			if res.resp != nil {
				res.resp.Body.Close()
			}
			if res.err != nil && r.Context().Err() != nil {
				http.Error(w, "core proxy failed", 502)
				return
			}
			if !pause(r.Context(), delay, heartbeat.C, comment) {
				return
			}
			delay = min(delay*2, time.Second)
			continue
		}
		delay = 100 * time.Millisecond
		resp := res.resp
		if !started {
			for k, values := range resp.Header {
				for _, v := range values {
					w.Header().Add(k, v)
				}
			}
			// A restarted non-stream response can have a different transfer length.
			w.Header().Del("Content-Length")
		}
		if resp.Header.Get("X-VRAM-Edge-Tool-Error") != "" {
			resp.Body.Close()
			p.toolFailure(w)
			return
		}
		if !stream || !strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
			b, readErr := io.ReadAll(resp.Body)
			resp.Body.Close()
			if readErr != nil {
				if !pause(r.Context(), delay, heartbeat.C, comment) {
					return
				}
				continue
			}
			if !started {
				w.WriteHeader(resp.StatusCode)
			}
			if started && stream && resp.StatusCode >= 400 {
				b, _ = json.Marshal(map[string]any{"error": map[string]string{"message": string(b), "code": "core_reattach_failed"}})
				_, _ = w.Write(append(append([]byte("data: "), b...), []byte("\n\n")...))
			} else {
				_, _ = w.Write(b)
			}
			return
		}
		if resp.Header.Get("X-VRAM-Edge-Restart") != "" {
			if len(delivered.Events) > 0 {
				resp.Body.Close()
				p.toolFailure(w)
				return
			}
			delivered.Events = nil
		}
		if !started {
			w.WriteHeader(resp.StatusCode)
			started = true
		}
		done, writeErr := copySSE(resp.Body, w, &delivered.Events)
		resp.Body.Close()
		if done && len(delivered.Events) > 0 {
			var terminal struct {
				Error struct {
					Code string `json:"code"`
				} `json:"error"`
			}
			if json.Unmarshal(delivered.Events[len(delivered.Events)-1], &terminal) == nil && terminal.Error.Code == "edge_tool_resume_unsafe" {
				p.ToolInterruptions.Add(1)
			}
		}
		if writeErr != nil || done {
			return
		}
		if !pause(r.Context(), delay, heartbeat.C, comment) {
			return
		}
	}
}

// HTTPHandler exposes the proxy on the explicitly LAN-scoped plaintext
// listener. Its network and browser-origin checks run before any core request.
func (p *Proxy) HTTPHandler() http.Handler {
	addr, _, _ := net.SplitHostPort(p.cfg.HTTPListenAddr)
	listenerIP := net.ParseIP(addr)
	allowed := make([]*net.IPNet, 0, len(p.cfg.HTTPAllowedCIDRs))
	for _, raw := range p.cfg.HTTPAllowedCIDRs {
		_, block, err := net.ParseCIDR(raw)
		if err == nil {
			allowed = append(allowed, block)
		}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peerHost, _, err := net.SplitHostPort(r.RemoteAddr)
		peer := net.ParseIP(peerHost)
		if err != nil || peer == nil || !inCIDRs(peer, allowed) {
			http.Error(w, "LAN HTTP listener: source is outside the allowed CIDRs", http.StatusForbidden)
			return
		}
		if !allowedHTTPHost(r.Host, listenerIP, p.cfg.HTTPAllowedHosts) {
			http.Error(w, "LAN HTTP listener: Host is not allowed", http.StatusForbidden)
			return
		}
		if !replayable(r.Method) {
			if origin := r.Header.Get("Origin"); origin != "" && !originMatchesHost(origin, r.Host) {
				http.Error(w, "LAN HTTP listener: cross-origin request is not allowed", http.StatusForbidden)
				return
			}
		}
		_, hasAuthorization := r.Header[http.CanonicalHeaderKey("Authorization")]
		_, hasCSRFToken := r.Header[http.CanonicalHeaderKey("X-CSRF-Token")]
		if hasAuthorization || hasCSRFToken || hasSessionCookie(r) || rejectsPlainHTTPPath(r) {
			http.Error(w, "LAN HTTP listener accepts tokenless requests only; use HTTPS for authentication", http.StatusUpgradeRequired)
			return
		}
		ctx := context.WithValue(r.Context(), listenerSchemeKey{}, "http")
		p.ServeHTTP(w, r.WithContext(ctx))
	})
}

func hasSessionCookie(r *http.Request) bool {
	for _, cookie := range r.Cookies() {
		if cookie.Name == "vg_ui_session" || cookie.Name == "vg_admin_session" {
			return true
		}
	}
	return false
}

var plainHTTPProtectedMux, plainHTTPProtectedPatterns = makePlainHTTPProtectedMux()

func makePlainHTTPProtectedMux() (*http.ServeMux, map[string]struct{}) {
	mux := http.NewServeMux()
	patterns := make(map[string]struct{})
	for _, pattern := range securedroutes.Patterns() {
		mux.HandleFunc(pattern, func(http.ResponseWriter, *http.Request) {})
		patterns[pattern] = struct{}{}
	}
	return mux, patterns
}

// IsPlainHTTPProtectedPath reports whether the same method and path pattern
// matching used by the core router classifies a request as credential-bearing.
func IsPlainHTTPProtectedPath(r *http.Request) bool {
	_, pattern := plainHTTPProtectedMux.Handler(r)
	_, ok := plainHTTPProtectedPatterns[pattern]
	if ok && replayable(r.Method) && (pattern == securedroutes.CloudProviderCollection || pattern == securedroutes.CloudProviderSubtree) {
		return false
	}
	return ok
}

// rejectsPlainHTTPPath blocks protected routes and ambiguous encoded path
// separators/dot segments beneath protected route prefixes. Other LAN traffic
// may legitimately use encoded separators and dots in model and workflow IDs.
func rejectsPlainHTTPPath(r *http.Request) bool {
	if IsPlainHTTPProtectedPath(r) {
		return true
	}
	if !underPlainHTTPProtectedPrefix(r.URL.Path) {
		return false
	}
	escapedPath := strings.ToLower(r.URL.EscapedPath())
	for _, encoded := range []string{"%2f", "%5c", "%2e"} {
		if strings.Contains(escapedPath, encoded) {
			return true
		}
	}
	for _, segment := range strings.Split(r.URL.Path, "/") {
		if segment == "." || segment == ".." {
			return true
		}
	}
	return false
}

func underPlainHTTPProtectedPrefix(path string) bool {
	path = strings.ToLower(pathpkg.Clean(path))
	for _, route := range securedroutes.Patterns() {
		fields := strings.Fields(route)
		pattern := strings.ToLower(fields[len(fields)-1])
		prefix := pattern
		if wildcard := strings.IndexByte(prefix, '{'); wildcard >= 0 {
			prefix = prefix[:wildcard]
		}
		prefix = strings.TrimSuffix(prefix, "/") + "/"
		if path == strings.TrimSuffix(prefix, "/") || strings.HasPrefix(path, prefix) {
			return true
		}
	}
	return false
}

// TLSHandler marks requests with the client-facing scheme before they reach
// the controller over the trusted Unix socket.
func (p *Proxy) TLSHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := context.WithValue(r.Context(), listenerSchemeKey{}, "https")
		p.ServeHTTP(w, r.WithContext(ctx))
	})
}

func inCIDRs(ip net.IP, blocks []*net.IPNet) bool {
	for _, block := range blocks {
		if block.Contains(ip) {
			return true
		}
	}
	return false
}

func allowedHTTPHost(requestHost string, listenerIP net.IP, names []string) bool {
	host, _, err := net.SplitHostPort(requestHost)
	if err != nil {
		host = requestHost
	}
	if ip := net.ParseIP(strings.Trim(host, "[]")); ip != nil && ip.Equal(listenerIP) {
		return true
	}
	for _, name := range names {
		if strings.EqualFold(strings.TrimSuffix(host, "."), strings.TrimSuffix(name, ".")) {
			return true
		}
	}
	return false
}

func originMatchesHost(origin, requestHost string) bool {
	parsed, err := url.Parse(origin)
	return err == nil && parsed.Scheme != "" && parsed.Host != "" && strings.EqualFold(parsed.Host, requestHost)
}

// serveJob holds synchronous job calls over controller restarts. Large bodies
// spill to disk so multipart uploads do not occupy hundreds of MiB of RAM.
func (p *Proxy) serveJob(w http.ResponseWriter, r *http.Request) {
	if p.active.Add(1) > int64(p.cfg.MaxHeldRequests) {
		p.active.Add(-1)
		http.Error(w, "edge hold limit reached", http.StatusServiceUnavailable)
		return
	}
	defer p.active.Add(-1)
	limit := int64(256 << 20)
	if r.ContentLength > limit {
		http.Error(w, "request body exceeds edge limit", http.StatusRequestEntityTooLarge)
		return
	}
	var memory bytes.Buffer
	var file *os.File
	defer func() {
		if file != nil {
			name := file.Name()
			file.Close()
			os.Remove(name)
		}
	}()
	buf := make([]byte, 64<<10)
	var size int64
	for {
		n, err := r.Body.Read(buf)
		if n > 0 {
			size += int64(n)
			if size > limit {
				http.Error(w, "request body exceeds edge limit", http.StatusRequestEntityTooLarge)
				return
			}
			if file == nil && size > 4<<20 {
				file, err = os.CreateTemp("", "vram-edge-body-*")
				if err != nil {
					http.Error(w, "edge body buffering failed", 500)
					return
				}
				if _, err = file.Write(memory.Bytes()); err != nil {
					http.Error(w, "edge body buffering failed", 500)
					return
				}
				memory.Reset()
			}
			if file != nil {
				if _, err = file.Write(buf[:n]); err != nil {
					http.Error(w, "edge body buffering failed", 500)
					return
				}
			} else {
				_, _ = memory.Write(buf[:n])
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			http.Error(w, "request body read failed", 400)
			return
		}
	}
	if file != nil {
		if err := file.Sync(); err != nil {
			http.Error(w, "edge body buffering failed", 500)
			return
		}
	}
	var raw []byte
	if file == nil {
		raw = memory.Bytes()
	}
	var rid [16]byte
	if _, err := rand.Read(rid[:]); err != nil {
		http.Error(w, "request identity unavailable", 500)
		return
	}
	// ServeHTTP already removed caller-supplied edge metadata. Preserve the
	// listener scheme and remote identity while assigning this path's request ID.
	r.Header.Set(RequestHeader, hex.EncodeToString(rid[:]))
	r.Header.Set("X-VRAM-Edge-Remote", r.RemoteAddr)
	delay := 100 * time.Millisecond
	for r.Context().Err() == nil {
		req := r.Clone(r.Context())
		req.URL.Scheme = "http"
		req.URL.Host = "core"
		req.RequestURI = ""
		req.Header = r.Header.Clone()
		req.ContentLength = size
		if file != nil {
			if _, err := file.Seek(0, io.SeekStart); err != nil {
				http.Error(w, "edge body replay failed", 500)
				return
			}
			req.Body = io.NopCloser(io.NewSectionReader(file, 0, size))
		} else {
			req.Body = io.NopCloser(bytes.NewReader(raw))
		}
		resp, err := p.transport.RoundTrip(req)
		if err == nil && !(resp.StatusCode == 503 && resp.Header.Get(DrainingHeader) != "") {
			result, readErr := io.ReadAll(resp.Body)
			resp.Body.Close()
			if readErr != nil {
				if !pause(r.Context(), delay, make(chan time.Time), func() {}) {
					return
				}
				delay = min(delay*2, time.Second)
				continue
			}
			for k, vs := range resp.Header {
				for _, v := range vs {
					w.Header().Add(k, v)
				}
			}
			w.WriteHeader(resp.StatusCode)
			_, _ = w.Write(result)
			return
		}
		if resp != nil {
			resp.Body.Close()
		}
		if err != nil && !unreachable(err) {
			http.Error(w, "core proxy failed", 502)
			return
		}
		if !pause(r.Context(), delay, make(chan time.Time), func() {}) {
			return
		}
		delay = min(delay*2, time.Second)
	}
}

func (p *Proxy) toolFailure(w http.ResponseWriter) {
	p.ToolInterruptions.Add(1)
	_, _ = io.WriteString(w, "data: {\"error\":{\"message\":\"stream interrupted after tool-call output; partial tool calls cannot be resumed safely\",\"code\":\"edge_tool_resume_unsafe\"}}\n\n")
	_ = http.NewResponseController(w).Flush()
}

// A complete event is the smallest unit the client can observe and replay.
func copySSE(src io.Reader, w http.ResponseWriter, events *[]json.RawMessage) (bool, error) {
	reader := bufio.NewReader(src)
	var block bytes.Buffer
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			block.Write(line)
		}
		if bytes.Equal(line, []byte("\n")) || bytes.Equal(line, []byte("\r\n")) {
			b := append([]byte(nil), block.Bytes()...)
			block.Reset()
			n, e := w.Write(b)
			if e != nil {
				return false, e
			}
			if n != len(b) {
				return false, io.ErrShortWrite
			}
			if e = http.NewResponseController(w).Flush(); e != nil {
				return false, e
			}
			done := false
			for _, l := range bytes.Split(b, []byte("\n")) {
				data, ok := bytes.CutPrefix(bytes.TrimSpace(l), []byte("data:"))
				if !ok {
					continue
				}
				data = bytes.TrimSpace(data)
				if bytes.Equal(data, []byte("[DONE]")) {
					done = true
					continue
				}
				if json.Valid(data) {
					*events = append(*events, append(json.RawMessage(nil), data...))
					var v struct {
						Type  string          `json:"type"`
						Error json.RawMessage `json:"error"`
					}
					_ = json.Unmarshal(data, &v)
					// An error event ends the stream: reattaching would only
					// find the same failed workload.
					if v.Type == "response.completed" || v.Type == "error" || len(v.Error) > 0 {
						done = true
					}
				}
			}
			if done {
				return true, nil
			}
		}
		if err != nil {
			return false, nil
		}
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func unreachable(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

// neverSent is a failed dial: the core cannot have seen the request.
func neverSent(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "dial"
}

func replayable(method string) bool {
	return method == http.MethodGet || method == http.MethodHead || method == http.MethodOptions
}

func pause(ctx context.Context, d time.Duration, tick <-chan time.Time, comment func()) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-t.C:
			return true
		case <-tick:
			comment()
		}
	}
}

func (p *Proxy) forward(r *http.Request) (*http.Response, error) {
	// Upgrade bodies stay live; ordinary bodies can be replayed before acceptance.
	var body []byte
	if r.Body != nil {
		var err error
		body, err = io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		r.Body.Close()
	}
	delay := 100 * time.Millisecond
	for {
		req := r.Clone(r.Context())
		if body != nil {
			req.Body = io.NopCloser(bytes.NewReader(body))
		}
		resp, err := p.transport.RoundTrip(req)
		if err == nil && !(resp.StatusCode == 503 && resp.Header.Get(DrainingHeader) != "") {
			return resp, nil
		}
		if resp != nil {
			resp.Body.Close()
		}
		if err != nil && !unreachable(err) {
			return nil, err
		}
		// A connection that broke after the request was sent may already
		// have been acted on: only reads may be sent again.
		if err != nil && !neverSent(err) && !replayable(r.Method) {
			return nil, err
		}
		t := time.NewTimer(delay)
		select {
		case <-r.Context().Done():
			t.Stop()
			return nil, r.Context().Err()
		case <-t.C:
		}
		delay = min(2*delay, time.Second)
	}
}
