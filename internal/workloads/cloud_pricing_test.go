package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestCloudCheapestEligibleProvider(t *testing.T) {
	ctx := context.Background()
	backend := func() *httptest.Server {
		return httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/models" {
				fmt.Fprint(w, `{"data":[{"id":"provider/gemma"}]}`)
				return
			}
			cloudSSE(w)
		}))
	}
	cheapServer, expensiveServer := backend(), backend()
	defer cheapServer.Close()
	defer expensiveServer.Close()
	backing := store.NewMemoryStore()
	local := simpleTestTarget("z-local", cheapServer.URL, "gemma", []string{"gemma"}, 1)
	m := newSimpleSchedulerManager(t, backing, local)
	s, expensive := managedCloud(t, backing, m, expensiveServer.URL+"/v1", expensiveServer.Client())
	cheap := expensive
	cheap.ID = "z-cheap"
	cheap.BaseURL = cheapServer.URL + "/v1"
	cheap.Models = append([]domain.CloudModel(nil), expensive.Models...)
	cheap.Models[0].InputUSDPerM = 100000
	cheap.Models[0].OutputUSDPerM = 200000
	cheap, err := s.Put(ctx, cheap, "hidden-provider-key-1234")
	if err != nil {
		t.Fatal(err)
	}
	if err = m.ApplyCloudProviders(ctx); err != nil {
		t.Fatal(err)
	}
	choose := func(id, want string) *domain.Workload {
		t.Helper()
		w := cloudWork(id)
		candidates, req := cloudCandidates(t, m, w)
		target, _, ok := m.claimSimpleLLMRoute(w, req, candidates, nil, time.Now())
		if !ok || target.ID != want {
			t.Fatalf("%s: got %s want %s (claimed %v)", id, target.ID, want, ok)
		}
		return w
	}
	choose("local", "z-local")
	choose("cheap-1", "cloud-z-cheap")
	choose("cheap-2", "cloud-z-cheap")
	choose("cheap-full", "cloud-cw")
	m.simpleLLMRelease("cheap-full")
	m.simpleLLMRelease("cheap-1")
	m.simpleLLMRelease("cheap-2")
	m.recordProviderFailure(m.targetByID("cloud-z-cheap"), &BackendError{Status: 429, Retryable: true})
	choose("cheap-backoff", "cloud-cw")
	m.simpleLLMRelease("cheap-backoff")
	m.recordProviderSuccess(m.targetByID("cloud-z-cheap"))
	_, err = backing.AddCloudSpend(ctx, domain.CloudSpend{Day: time.Now().UTC().Format("2006-01-02"), ProviderID: cheap.ID, SpentMicros: int64(cheap.DailyCapUSD)})
	if err != nil {
		t.Fatal(err)
	}
	if err = m.ApplyCloudProviders(ctx); err != nil {
		t.Fatal(err)
	}
	choose("cheap-cap", "cloud-cw")
	m.simpleLLMRelease("cheap-cap")
	if _, err = s.Grant(ctx, cheap.ID, 1000000); err != nil {
		t.Fatal(err)
	}
	choose("grant", "cloud-z-cheap")
	m.simpleLLMRelease("grant")
	cheap.Models[0].ContextLimit = 2
	if _, err = s.Put(ctx, cheap, ""); err != nil {
		t.Fatal(err)
	}
	if err = m.ApplyCloudProviders(ctx); err != nil {
		t.Fatal(err)
	}
	choose("cheap-context", "cloud-cw")
	m.simpleLLMRelease("cheap-context")
	m.simpleLLMRelease("local")
	choose("local-again", "z-local")
	m.simpleLLMRelease("local-again")
}

func TestCloudRequestCostAndTieBreakers(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := newSimpleSchedulerManager(t, backing)
	s, a := managedCloud(t, backing, m, "https://example.invalid/v1", nil)
	a.Slots = 4
	a.Models[0].InputUSDPerM = 100000
	a.Models[0].OutputUSDPerM = 10000000
	if _, err := s.Put(ctx, a, ""); err != nil {
		t.Fatal(err)
	}
	b := a
	b.ID = "z-output-cheap"
	b.Models = append([]domain.CloudModel(nil), a.Models...)
	b.Models[0].InputUSDPerM = 10000000
	b.Models[0].OutputUSDPerM = 100000
	if _, err := s.Put(ctx, b, "hidden-provider-key-1234"); err != nil {
		t.Fatal(err)
	}
	if err := m.ApplyCloudProviders(ctx); err != nil {
		t.Fatal(err)
	}
	choose := func(id string, prompt, output int, want string) {
		t.Helper()
		w := cloudWork(id)
		w.Request.Payload = json.RawMessage(fmt.Sprintf(`{"model":"gemma","messages":[],"max_tokens":%d}`, output))
		req := Requirements{Model: "gemma", ContextTokens: prompt + output, OutputTokens: output}
		cs, _ := m.simpleLLMCandidates(ctx, w, req)
		target, _, ok := m.claimSimpleLLMRoute(w, req, cs, nil, time.Now())
		if !ok || target.ID != want {
			t.Fatalf("%s: got %s want %s", id, target.ID, want)
		}
	}
	choose("prompt-heavy", 1000, 1, "cloud-cw")
	m.simpleLLMRelease("prompt-heavy")
	choose("output-heavy", 1, 1000, "cloud-z-output-cheap")
	m.simpleLLMRelease("output-heavy")
	// Equal total cost: lexical id first, then the idle route despite its id.
	choose("tie-1", 100, 100, "cloud-cw")
	choose("tie-2", 100, 100, "cloud-z-output-cheap")
	m.simpleLLMRelease("tie-1")
	m.simpleLLMRelease("tie-2")
}
