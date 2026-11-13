package edge

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func unixCore(t *testing.T, socket string, handler http.Handler) *httptest.Server {
	t.Helper()
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewUnstartedServer(handler)
	s.Listener.Close()
	s.Listener = listener
	s.Start()
	return s
}

func TestCoreDownFiveSecondsHoldsNewRequest(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "core.sock")
	p := New(Config{CoreSocketPath: socket})
	defer p.Close()
	public := httptest.NewServer(p)
	defer public.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	result := make(chan string, 1)
	started := time.Now()
	go func() {
		req, _ := http.NewRequestWithContext(ctx, "POST", public.URL+"/v1/chat/completions", strings.NewReader(`{"stream":false,"model":"test"}`))
		req.Header.Set("Authorization", "Bearer test-only-placeholder")
		req.Header.Set(RequestHeader, "untrusted-id")
		resp, err := public.Client().Do(req)
		if err != nil {
			result <- err.Error()
			return
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		result <- fmt.Sprint(resp.StatusCode, ":", string(raw))
	}()
	select {
	case got := <-result:
		t.Fatalf("answered during downtime: %s", got)
	case <-time.After(5 * time.Second):
	}
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-only-placeholder" {
			t.Error("Authorization changed")
		}
		if id := r.Header.Get(RequestHeader); len(id) != 32 || id == "untrusted-id" {
			t.Errorf("edge identity=%q", id)
		}
		io.WriteString(w, "held and served")
	}))
	defer core.Close()
	select {
	case got := <-result:
		if got != "200:held and served" {
			t.Fatal(got)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if time.Since(started) < 5*time.Second {
		t.Fatal("did not hold for downtime")
	}
}

func TestDrainingCoreReplaysIdenticalBody(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "core.sock")
	calls := 0
	id := ""
	const body = `{"stream":true,"model":"test","messages":[{"role":"user","content":"hello"}]}`
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		raw, _ := io.ReadAll(r.Body)
		if string(raw) != body {
			t.Error("body changed")
		}
		if calls == 1 {
			id = r.Header.Get(RequestHeader)
			w.Header().Set(DrainingHeader, "1")
			w.WriteHeader(503)
			return
		}
		if r.Header.Get(RequestHeader) != id {
			t.Error("edge ID changed")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n")
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket})
	defer p.Close()
	public := httptest.NewServer(p)
	defer public.Close()
	resp, err := public.Client().Post(public.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(raw), "ok") || calls != 2 {
		t.Fatalf("response=%s calls=%d", raw, calls)
	}
}

func TestGenericWebsocketPassesThrough(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "core.sock")
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-only-placeholder" {
			t.Error("Authorization changed")
		}
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer c.CloseNow()
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		kind, b, err := c.Read(ctx)
		if err == nil {
			_ = c.Write(ctx, kind, b)
		}
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket})
	defer p.Close()
	public := httptest.NewServer(p)
	defer public.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h := http.Header{}
	h.Set("Authorization", "Bearer test-only-placeholder")
	c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(public.URL, "http")+"/ws", &websocket.DialOptions{HTTPHeader: h})
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	if err = c.Write(ctx, websocket.MessageText, []byte("node heartbeat")); err != nil {
		t.Fatal(err)
	}
	_, b, err := c.Read(ctx)
	if err != nil || string(b) != "node heartbeat" {
		t.Fatalf("echo=%s err=%v", b, err)
	}
}

func TestCopySSETracksOnlyCompleteWrittenEvents(t *testing.T) {
	var events []json.RawMessage
	w := httptest.NewRecorder()
	done, err := copySSE(strings.NewReader("data: {\"choices\":[{\"delta\":{\"content\":\"a\"}}]}\n\ndata: {\"partial\":"), w, &events)
	if err != nil || done || len(events) != 1 || strings.Contains(w.Body.String(), "partial") {
		t.Fatalf("done=%t err=%v events=%d raw=%q", done, err, len(events), w.Body.String())
	}
}

func TestStreamingHoldSendsKeepalive(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "missing.sock")
	p := New(Config{CoreSocketPath: socket})
	defer p.Close()
	public := httptest.NewServer(p)
	defer public.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 13*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "POST", public.URL+"/v1/chat/completions", strings.NewReader(`{"stream":true,"model":"test"}`))
	started := time.Now()
	resp, err := public.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil || line != ": core restarting\n" || time.Since(started) < 9*time.Second {
		t.Fatalf("keepalive=%q elapsed=%s error=%v", line, time.Since(started), err)
	}
}

func TestNonInferencePostIsNotReplayedAfterCoreAcceptedIt(t *testing.T) {
	if neverSent(&net.OpError{Op: "read", Err: io.ErrUnexpectedEOF}) || !neverSent(&net.OpError{Op: "dial", Err: io.EOF}) {
		t.Fatal("dial classification")
	}
	if replayable(http.MethodPost) || !replayable(http.MethodGet) {
		t.Fatal("method classification")
	}
}

func TestTokenlessForwarding(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "core.sock")
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Errorf("edge invented Authorization: %q", r.Header.Get("Authorization"))
		}
		remote := r.Header.Get("X-VRAM-Edge-Remote")
		if remote == "198.51.100.9:4444" {
			t.Fatal("edge forwarded caller-spoofed remote identity")
		}
		host, _, err := net.SplitHostPort(remote)
		if err != nil || !net.ParseIP(host).IsLoopback() {
			t.Errorf("edge remote=%q err=%v", remote, err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket})
	defer p.Close()
	public := httptest.NewServer(p)
	defer public.Close()

	request, err := http.NewRequest(http.MethodGet, public.URL+"/auth/whoami", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-VRAM-Edge-Remote", "198.51.100.9:4444")
	request.Header.Set("X-Forwarded-For", "198.51.100.9")
	response, err := public.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		t.Fatalf("status=%d", response.StatusCode)
	}
}
