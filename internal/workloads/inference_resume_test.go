package workloads

import (
	"context"
	"encoding/json"
	"testing"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestPhase4aResumePlansUseDeliveredText(t *testing.T) {
	for _, tc := range []struct{ name, kind, body, event, key string }{
		{"chat", "llm.chat", `{"messages":[{"role":"user","content":"question"}],"max_tokens":20}`, `{"choices":[{"index":0,"delta":{"content":"prefix "}}]}`, "messages"},
		{"completion", WorkloadTypeCompletion, `{"prompt":"question ","max_tokens":20}`, `{"choices":[{"index":0,"text":"prefix "}]}`, "prompt"},
		{"responses", WorkloadTypeResponses, `{"input":"question","max_output_tokens":20}`, `{"type":"response.output_text.delta","delta":"prefix "}`, "input"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newStreamSession(nil)
			s.partial = newStreamAggregate(tc.kind == WorkloadTypeCompletion)
			s.recordForwardedLocked(append([]byte("data: "), []byte(tc.event)...))
			s.poolPaused = true
			req := domain.WorkloadRequest{WorkloadType: tc.kind, Payload: json.RawMessage(tc.body)}
			plan, err := s.poolResumePlan(req, &domain.ExecutionPlan{Material: req.Payload})
			if err != nil {
				t.Fatal(err)
			}
			var body map[string]any
			_ = json.Unmarshal(plan.Material, &body)
			if tc.key == "prompt" {
				if body["prompt"] != "question prefix " {
					t.Fatalf("prompt=%v", body["prompt"])
				}
			} else {
				messages := body[tc.key].([]any)
				assistant := messages[len(messages)-1].(map[string]any)
				if assistant["role"] != "assistant" || assistant["content"] != "prefix " {
					t.Fatalf("assistant=%v", assistant)
				}
			}
			key := "max_tokens"
			if tc.kind == WorkloadTypeResponses {
				key = "max_output_tokens"
			}
			if body[key].(float64) >= 20 {
				t.Fatal("resume renewed generation allowance")
			}
		})
	}
}

func TestPhase4aRetryEdgeAliasSurvivesAnotherRestart(t *testing.T) {
	backing := store.NewMemoryStore()
	ctx := context.Background()
	now := time.Now()
	req := domain.WorkloadRequest{ID: "original", PrincipalID: "test-principal", OwnerID: "test-owner", Plane: domain.PlaneOpenAI, EdgeRequestID: "first-edge", RequestFingerprint: "identical-body"}
	until := now.Add(time.Hour)
	_, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: req, Status: domain.WorkloadSucceeded, CreatedAt: now, InlineOutput: json.RawMessage(`{"answer":"held"}`), HeldUntil: &until})
	if err != nil {
		t.Fatal(err)
	}
	manager := NewManager(quietLogger(), backing, time.Second)
	req.EdgeRequestID = "retry-edge"
	row, err := manager.LookupInference(ctx, req, nil)
	if err != nil || !row.HeldConsumed {
		t.Fatalf("claim=%+v err=%v", row, err)
	}
	restarted := NewManager(quietLogger(), backing, time.Second)
	row, err = restarted.LookupInference(ctx, req, nil)
	if err != nil || row.Request.ID != "original" {
		t.Fatalf("edge retry after restart: row=%+v err=%v", row, err)
	}
	for _, id := range []string{"first-edge", "retry-edge"} {
		req.EdgeRequestID = id
		if _, err := restarted.LookupInference(ctx, req, nil); err != nil {
			t.Fatalf("lost %s: %v", id, err)
		}
	}
}

func TestPhase4aResponsesToolDeltaCannotPrefill(t *testing.T) {
	delivered := &domain.EdgeDelivered{Events: []json.RawMessage{json.RawMessage(`{"type":"response.function_call_arguments.delta","delta":"{"}`)}}
	if !DeliveredToolCalls(delivered) {
		t.Fatal("Responses tool output was accepted as text")
	}
}

func TestPhase4aResponsesHeldAnswerIncludesPrefill(t *testing.T) {
	aggregate := newStreamAggregate(false)
	aggregate.add([]byte(`{"choices":[{"index":0,"delta":{"content":"prefix suffix"}}]}`))
	raw := combinedResponseOutput(json.RawMessage(`{"id":"test-response","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"suffix"}]}]}`), aggregate)
	var response struct {
		Output []struct{ Content []struct{ Text string } }
	}
	if err := json.Unmarshal(raw, &response); err != nil {
		t.Fatal(err)
	}
	if response.Output[0].Content[0].Text != "prefix suffix" {
		t.Fatalf("held response lost prefill: %s", raw)
	}
}
