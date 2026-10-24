package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/workloads"
)

func TestEmbeddedNodeSetupPackDefinitionsMatchDeploymentManifests(t *testing.T) {
	root := filepath.Join("..", "..", "deploy", "packs")
	for _, name := range []string{"llm", "speech", "comfy"} {
		b, err := os.ReadFile(filepath.Join(root, name, "pack.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		var source setupPackDefinition
		if err := yaml.Unmarshal(b, &source); err != nil {
			t.Fatal(err)
		}
		var embedded setupPackDefinition
		for _, candidate := range readSetupPackDefinitions() {
			if candidate.Name == name {
				embedded = candidate
			}
		}
		if source.Name != name {
			t.Fatalf("unexpected deployment pack: %+v", source)
		}
		if source.Status == "not_implemented" {
			if embedded.Name != "" {
				t.Fatalf("unimplemented pack %q became installable", name)
			}
			continue
		}
		if embedded.Name != source.Name || embedded.Status != source.Status || strings.Join(embedded.RequiredGPUVendors, ",") != strings.Join(source.RequiredGPUVendors, ",") || strings.Join(sortedMapPairs(embedded.ModelDirs), ",") != strings.Join(sortedMapPairs(source.ModelDirs), ",") {
			t.Fatalf("embedded pack %q differs from deploy/packs manifest: source=%+v embedded=%+v", name, source, embedded)
		}
	}
}

func sortedMapPairs(values map[string]string) []string {
	pairs := make([]string, 0, len(values))
	for key, value := range values {
		pairs = append(pairs, key+"="+value)
	}
	sort.Strings(pairs)
	return pairs
}

func setupNodeForSetup(t *testing.T, srv *Server, nodeID, vendor string, vram int64) {
	t.Helper()
	node := &domain.Node{ID: nodeID, Name: nodeID, SetupStatus: "needs_setup", MaxAcceleratorsPerWorkload: 1, Accelerators: []domain.Accelerator{{ID: nodeID + "-gpu0", NodeID: nodeID, Vendor: vendor, VRAMTotalMB: vram}}}
	if _, err := srv.nodes.UpsertNode(context.Background(), node); err != nil {
		t.Fatal(err)
	}
}

func adminSetupRequest(srv *Server, method, path string, body []byte, key string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, bytes.NewReader(body))
	req.RemoteAddr = "127.0.0.1:1234"
	req.Header.Set("Authorization", "Bearer admin-token")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	return rec
}

func TestNodeSetupListsOnlyGPUCompatiblePacksAndModelsThatFit(t *testing.T) {
	srv, _, cancel := testServer(t)
	defer cancel()
	setupNodeForSetup(t, srv, "setup-node", "amd", 16000)
	srv.workloads.RegisterTarget(workloads.Target{ID: "llama", Adapter: "llama", Models: []string{"small", "large"}})
	srv.workloads.ObserveDisk(planner.DiskInventory{NodeID: "model-source", Sources: []planner.DiskSource{{ID: "source", Reachable: true, Files: []planner.DiskFile{{Model: "small", Path: "/models/small.gguf", Identity: planner.DiskIdentity{Size: 8 << 30}}, {Model: "large", Path: "/models/large.gguf", Identity: planner.DiskIdentity{Size: 20 << 30}}}}}})
	response := adminSetupRequest(srv, http.MethodGet, "/admin/api/nodes/setup-node/setup", nil, "")
	if response.Code != 200 {
		t.Fatalf("GET setup: %d %s", response.Code, response.Body.String())
	}
	var got struct {
		Available []struct {
			Name   string       `json:"name"`
			Models []setupModel `json:"models"`
		} `json:"available_packs"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	seen := map[string]map[string]bool{}
	for _, p := range got.Available {
		seen[p.Name] = map[string]bool{}
		for _, m := range p.Models {
			seen[p.Name][m.Name] = true
		}
	}
	if seen["speech"] != nil || seen["llm"] == nil || seen["comfy"] != nil {
		t.Fatalf("GPU pack filtering failed: %+v", seen)
	}
	if !seen["llm"]["small"] || seen["llm"]["large"] {
		t.Fatalf("model VRAM fit filtering failed: %+v", seen["llm"])
	}
}

func TestNodeSetupQueuesDiskSyncBeforeInstallAndIsIdempotent(t *testing.T) {
	srv, _, cancel := testServer(t)
	defer cancel()
	srv.commandSecret = bytes.Repeat([]byte("s"), 32)
	setupNodeForSetup(t, srv, "setup-node", "nvidia", 16000)
	srv.workloads.RegisterTarget(workloads.Target{ID: "llama", Adapter: "llama", Models: []string{"small"}})
	srv.workloads.ObserveDisk(planner.DiskInventory{NodeID: "setup-node", Directories: []planner.DiskDirectory{{Path: "/models", FreeBytes: 100 << 30}}})
	srv.workloads.ObserveDisk(planner.DiskInventory{NodeID: "source-node", Sources: []planner.DiskSource{{ID: "configured-source", Reachable: true, Files: []planner.DiskFile{{Model: "small", Path: "/source/small.gguf", Identity: planner.DiskIdentity{Size: 8 << 30, SHA256: "sample"}}}}}})
	body, _ := json.Marshal(map[string]any{"packs": []any{map[string]any{"name": "llm", "models": []string{"small"}}}})
	first := adminSetupRequest(srv, http.MethodPost, "/admin/api/nodes/setup-node/setup", body, "setup-key")
	if first.Code != 202 {
		t.Fatalf("POST setup: %d %s", first.Code, first.Body.String())
	}
	commands, err := srv.workloadStore.ListNodeCommands(context.Background(), "setup-node", 20)
	if err != nil || len(commands) != 1 || commands[0].Command != "disk_sync" {
		t.Fatalf("expected sync first: %#v err=%v", commands, err)
	}
	srv.nodeSetupMu.Lock()
	srv.nodeSetupPlans = make(map[string]*nodeSetupPlan) // simulate a controller process restart; durable plan is reloaded on GET
	srv.nodeSetupMu.Unlock()
	srv.workloads.ObserveDisk(planner.DiskInventory{NodeID: "setup-node", Directories: []planner.DiskDirectory{{Path: "/models", FreeBytes: 90 << 30}}, Files: []planner.DiskFile{{Model: "small", Path: "/models/small.gguf", Identity: planner.DiskIdentity{Size: 8 << 30, SHA256: "sample"}}}})
	progress := adminSetupRequest(srv, http.MethodGet, "/admin/api/nodes/setup-node/setup", nil, "")
	if progress.Code != 200 {
		t.Fatalf("GET progress: %d %s", progress.Code, progress.Body.String())
	}
	commands, err = srv.workloadStore.ListNodeCommands(context.Background(), "setup-node", 20)
	if err != nil || len(commands) != 2 {
		t.Fatalf("expected sync and install: %#v err=%v", commands, err)
	}
	var syncCommand, installCommand *domain.NodeCommand
	for _, command := range commands {
		if command.Command == "disk_sync" {
			syncCommand = command
		}
		if command.Command == "install_pack" {
			installCommand = command
		}
	}
	if syncCommand == nil || installCommand == nil || syncCommand.CreatedAt.After(installCommand.CreatedAt) {
		t.Fatalf("sync/install order wrong: %+v", commands)
	}
	replay := adminSetupRequest(srv, http.MethodPost, "/admin/api/nodes/setup-node/setup", body, "setup-key")
	if replay.Code != 202 {
		t.Fatalf("idempotent replay: %d %s", replay.Code, replay.Body.String())
	}
	commands, _ = srv.workloadStore.ListNodeCommands(context.Background(), "setup-node", 20)
	if len(commands) != 2 {
		t.Fatalf("replay duplicated commands: %d", len(commands))
	}
}

func TestNodeSetupCanRerunForModelAdditionsAndReportsCopyProgress(t *testing.T) {
	srv, _, cancel := testServer(t)
	defer cancel()
	srv.commandSecret = bytes.Repeat([]byte("s"), 32)
	setupNodeForSetup(t, srv, "setup-rerun", "nvidia", 16000)
	srv.workloads.RegisterTarget(workloads.Target{ID: "llama", Adapter: "llama", Models: []string{"small", "large"}})
	srv.workloads.ObserveDisk(planner.DiskInventory{NodeID: "setup-rerun", Directories: []planner.DiskDirectory{{Path: "/models", FreeBytes: 100 << 30}}, Files: []planner.DiskFile{{Model: "small", Path: "/models/small.gguf", Identity: planner.DiskIdentity{Size: 2 << 30}}}})
	srv.workloads.ObserveDisk(planner.DiskInventory{NodeID: "source", Sources: []planner.DiskSource{{ID: "nas", Reachable: true, Files: []planner.DiskFile{{Model: "small", Path: "/source/small.gguf", Identity: planner.DiskIdentity{Size: 2 << 30}}, {Model: "large", Path: "/source/large.gguf", Identity: planner.DiskIdentity{Size: 8 << 30}}}}}})
	post := func(model, key string) *httptest.ResponseRecorder {
		body, _ := json.Marshal(map[string]any{"packs": []any{map[string]any{"name": "llm", "models": []string{model}}}})
		return adminSetupRequest(srv, http.MethodPost, "/admin/api/nodes/setup-rerun/setup", body, key)
	}
	first := post("small", "run-one")
	if first.Code != http.StatusAccepted {
		t.Fatalf("first POST: %d %s", first.Code, first.Body.String())
	}
	var accepted map[string]any
	_ = json.Unmarshal(first.Body.Bytes(), &accepted)
	if accepted["setup_id"] != "run-one" {
		t.Fatalf("missing setup id: %v", accepted)
	}
	replay := post("small", "run-one")
	if replay.Code != http.StatusAccepted {
		t.Fatalf("idempotent replay: %d %s", replay.Code, replay.Body.String())
	}
	conflict := post("small", "run-two")
	var conflictBody map[string]any
	_ = json.Unmarshal(conflict.Body.Bytes(), &conflictBody)
	if conflict.Code != http.StatusConflict || conflictBody["setup_id"] != "run-one" {
		t.Fatalf("running conflict: %d %s", conflict.Code, conflict.Body.String())
	}
	commands, err := srv.workloadStore.ListNodeCommands(context.Background(), "setup-rerun", 20)
	if err != nil || len(commands) != 1 || commands[0].Command != "install_pack" {
		t.Fatalf("first run should install one pack: %+v, %v", commands, err)
	}
	now := time.Now().UTC()
	commands[0].Status, commands[0].CompletedAt, commands[0].UpdatedAt = domain.NodeCommandSucceeded, &now, now
	if _, err := srv.workloadStore.UpdateNodeCommand(context.Background(), commands[0]); err != nil {
		t.Fatal(err)
	}
	second := post("large", "run-two")
	if second.Code != http.StatusAccepted {
		t.Fatalf("second setup: %d %s", second.Code, second.Body.String())
	}
	commands, err = srv.workloadStore.ListNodeCommands(context.Background(), "setup-rerun", 20)
	if err != nil || len(commands) != 2 {
		t.Fatalf("second run should first sync the model: %+v, %v", commands, err)
	}
	fetch := planner.DiskFetch{NodeID: "setup-rerun", Model: "large", Identity: planner.DiskIdentity{Size: 8 << 30}}
	srv.workloads.ObserveDisk(planner.DiskInventory{NodeID: "setup-rerun", Directories: []planner.DiskDirectory{{Path: "/models", FreeBytes: 90 << 30}}, Copies: []planner.DiskCopy{{Fetch: fetch, Bytes: 2 << 30, State: "copying"}}})
	progress := adminSetupRequest(srv, http.MethodGet, "/admin/api/nodes/setup-rerun/setup", nil, "")
	var got struct {
		Progress struct {
			ChosenPacks  []setupPackChoice `json:"chosen_packs"`
			ChosenModels []string          `json:"chosen_models"`
			Copies       []struct {
				Model      string  `json:"model"`
				State      string  `json:"state"`
				BytesDone  int64   `json:"bytes_done"`
				BytesTotal int64   `json:"bytes_total"`
				Percent    float64 `json:"percent"`
			} `json:"model_copies"`
		} `json:"progress"`
		History []map[string]any `json:"history"`
	}
	if progress.Code != http.StatusOK || json.Unmarshal(progress.Body.Bytes(), &got) != nil {
		t.Fatalf("GET progress: %d %s", progress.Code, progress.Body.String())
	}
	if len(got.Progress.ChosenPacks) != 1 || strings.Join(got.Progress.ChosenModels, ",") != "large" || len(got.History) != 1 {
		t.Fatalf("latest plan/history missing: %+v", got)
	}
	if len(got.Progress.Copies) != 1 {
		t.Fatalf("per-model copy states missing: %+v", got.Progress.Copies)
	}
	var large struct {
		State       string
		Done, Total int64
		Percent     float64
	}
	for _, cp := range got.Progress.Copies {
		if cp.Model == "large" {
			large.State, large.Done, large.Total, large.Percent = cp.State, cp.BytesDone, cp.BytesTotal, cp.Percent
		}
	}
	if large.State != "copying" || large.Done != 2<<30 || large.Total != 8<<30 || large.Percent != 25 {
		t.Fatalf("copy progress incorrect: %+v", large)
	}
	srv.workloads.ObserveDisk(planner.DiskInventory{NodeID: "setup-rerun", Directories: []planner.DiskDirectory{{Path: "/models", FreeBytes: 90 << 30}}, Files: []planner.DiskFile{{Model: "small", Path: "/models/small.gguf", Identity: planner.DiskIdentity{Size: 2 << 30}}, {Model: "large", Path: "/models/large.gguf", Identity: planner.DiskIdentity{Size: 8 << 30}}}})
	_ = adminSetupRequest(srv, http.MethodGet, "/admin/api/nodes/setup-rerun/setup", nil, "")
	commands, err = srv.workloadStore.ListNodeCommands(context.Background(), "setup-rerun", 20)
	if err != nil || len(commands) != 3 {
		t.Fatalf("completed copy should reconfigure the installed pack: %+v, %v", commands, err)
	}
	var reconfigure *domain.NodeCommand
	for _, command := range commands {
		if command.IdempotencyKey == "run-two:install:llm" {
			reconfigure = command
		}
	}
	if reconfigure == nil {
		t.Fatalf("models-only run did not reconfigure installed pack: %+v", commands)
	}
	modelsRaw, _ := json.Marshal(reconfigure.Args["models"])
	var configured []string
	_ = json.Unmarshal(modelsRaw, &configured)
	if strings.Join(configured, ",") != "large,small" {
		t.Fatalf("new pack config must retain existing model and add selected one: %v", configured)
	}
}

func TestNodeSetupUsesMultiCardCapacityPackTargetsProjectorsAndPresence(t *testing.T) {
	srv, _, cancel := testServer(t)
	defer cancel()
	node := &domain.Node{ID: "two-card", Name: "two-card", SetupStatus: "needs_setup", MaxAcceleratorsPerWorkload: 2, Accelerators: []domain.Accelerator{
		{ID: "gpu10", NodeID: "two-card", Vendor: "nvidia", VRAMTotalMB: 10 * 1024},
		{ID: "gpu11", NodeID: "two-card", Vendor: "nvidia", VRAMTotalMB: 11 * 1024},
	}}
	if _, err := srv.nodes.UpsertNode(context.Background(), node); err != nil {
		t.Fatal(err)
	}
	srv.workloads.RegisterTarget(workloads.Target{ID: "llama-router", Adapter: "llama", Models: []string{"split-fit", "too-large", "already"}})
	srv.workloads.RegisterTarget(workloads.Target{ID: "speech-target", Adapter: "speech", Models: []string{"whisper-large-v3", "parakeet-tdt-0.6b-v3", "cohere-transcribe"}})
	srv.workloads.ObserveDisk(planner.DiskInventory{NodeID: "two-card", Files: []planner.DiskFile{{Model: "already", Path: "/models/already.gguf", Identity: planner.DiskIdentity{Size: 1 << 30}}}})
	srv.workloads.ObserveDisk(planner.DiskInventory{NodeID: "source", Sources: []planner.DiskSource{{ID: "nas", Reachable: true, Files: []planner.DiskFile{
		{Model: "split-fit", Path: "/models/split-fit.gguf", Identity: planner.DiskIdentity{Size: 14 << 30}},
		{Model: "split-fit-mmproj", Path: "/models/mmproj-split-fit.gguf", Identity: planner.DiskIdentity{Size: 2 * (1 << 30) / 3}},
		{Model: "too-large", Path: "/models/too-large.gguf", Identity: planner.DiskIdentity{Size: int64(17.25 * float64(1<<30))}},
		{Model: "mmproj-orphan", Path: "/models/orphan.mmproj", Identity: planner.DiskIdentity{Size: 3 << 30}},
		{Model: "already", Path: "/models/already.gguf", Identity: planner.DiskIdentity{Size: 1 << 30}},
		{Model: "whisper-large-v3", Path: "/models/whisper.gguf", Identity: planner.DiskIdentity{Size: 1 << 30}},
		{Model: "parakeet-tdt-0.6b-v3", Path: "/models/parakeet.gguf", Identity: planner.DiskIdentity{Size: 1 << 30}},
		{Model: "cohere-transcribe", Path: "/models/cohere.gguf", Identity: planner.DiskIdentity{Size: 1 << 30}},
	}}}})
	response := adminSetupRequest(srv, http.MethodGet, "/admin/api/nodes/two-card/setup", nil, "")
	if response.Code != 200 {
		t.Fatalf("GET setup: %d %s", response.Code, response.Body.String())
	}
	var got struct {
		Packs []struct {
			Name   string       `json:"name"`
			Models []setupModel `json:"models"`
		} `json:"available_packs"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	packs := map[string]map[string]setupModel{}
	for _, pack := range got.Packs {
		packs[pack.Name] = map[string]setupModel{}
		for _, model := range pack.Models {
			packs[pack.Name][model.Name] = model
		}
	}
	fit, ok := packs["llm"]["split-fit"]
	expectedEstimate := float64(1<<30) * 17.6
	if !ok || fit.FitMethod != "file_size_estimate" || float64(fit.EstimatedVRAMBytes) < expectedEstimate-2 || float64(fit.EstimatedVRAMBytes) > expectedEstimate+2 || strings.Join(fit.AcceleratorIDs, ",") != "gpu10,gpu11" {
		t.Fatalf("multi-card model fit missing or incorrect: %+v", fit)
	}
	if _, ok := packs["llm"]["too-large"]; ok {
		t.Fatalf("model with no context margin was offered: %+v", packs["llm"])
	}
	if _, ok := packs["llm"]["split-fit-mmproj"]; ok {
		t.Fatal("projector listed as a model")
	}
	if _, ok := packs["llm"]["mmproj-orphan"]; ok {
		t.Fatal("orphan projector listed as a model")
	}
	if !packs["llm"]["already"].Present {
		t.Fatalf("present model not marked: %+v", packs["llm"]["already"])
	}
	fetches, err := setupFetches("two-card", []setupPackChoice{{Name: "llm", Models: []string{"already"}}}, srv.workloads.DiskInventories())
	if err != nil || len(fetches) != 0 {
		t.Fatalf("present model should be excluded from POST copy step: fetches=%+v err=%v", fetches, err)
	}
	if len(packs["speech"]) != 3 || len(packs["llm"]) != 2 {
		t.Fatalf("pack-specific target models incorrect: llm=%v speech=%v", packs["llm"], packs["speech"])
	}
	for _, model := range []string{"whisper-large-v3", "parakeet-tdt-0.6b-v3", "cohere-transcribe"} {
		if _, ok := packs["speech"][model]; !ok {
			t.Errorf("speech target model %q missing", model)
		}
	}
}

func TestNodeSetupDirectoryModelsAndSpeechModelDirs(t *testing.T) {
	srv, _, cancel := testServer(t)
	defer cancel()
	node := &domain.Node{ID: "cache-node", Name: "cache-node", SetupStatus: "needs_setup", MaxAcceleratorsPerWorkload: 2, Accelerators: []domain.Accelerator{
		{ID: "gpu10", NodeID: "cache-node", Vendor: "nvidia", VRAMTotalMB: 10 * 1024},
		{ID: "gpu11", NodeID: "cache-node", Vendor: "nvidia", VRAMTotalMB: 11 * 1024},
	}}
	if _, err := srv.nodes.UpsertNode(context.Background(), node); err != nil {
		t.Fatal(err)
	}
	srv.workloads.RegisterTarget(workloads.Target{ID: "llama-router", Adapter: "llama", Models: []string{"gemma-4-31b-it", "qwen3.8-27b-q5_k_m"}})
	srv.workloads.RegisterTarget(workloads.Target{ID: "speech", Adapter: "speech", Models: []string{"whisper-large-v3", "parakeet-tdt-0.6b-v3", "cohere-transcribe"}})
	file := func(model, modelPath, name string, size int64) planner.DiskFile {
		return planner.DiskFile{Model: model, ModelPath: modelPath, Path: filepath.Join(modelPath, name), Directory: "/var/lib/vram-governor/model-cache", Identity: planner.DiskIdentity{Size: size, SHA256: strings.Repeat("a", 64)}}
	}
	local := []planner.DiskFile{
		file("gemma-4-31b-it", "/var/lib/vram-governor/model-cache/gemma-4-31b-it", "gemma-4-31b-it-q4_0.gguf", 17_000_000_000),
		file("gemma-4-31b-it", "/var/lib/vram-governor/model-cache/gemma-4-31b-it", "mmproj-gemma-4-31b-it.gguf", 600_000_000),
		file("whisper-large-v3", "/var/lib/vram-governor/model-cache/asr/whisper-large-v3", "model.bin", 4_000_000_000),
		file("parakeet-tdt-0.6b-v3-onnx", "/var/lib/vram-governor/model-cache/asr/parakeet-tdt-0.6b-v3-onnx", "encoder.onnx", 2_000_000_000),
		file("cohere-transcribe-03-2026", "/var/lib/vram-governor/model-cache/asr/cohere-transcribe-03-2026", "model.safetensors", 3_000_000_000),
	}
	qwen := planner.DiskFile{Model: "qwen3.8-27b-q5_k_m", Path: "/nas/qwen3.8-27b-q5_k_m.gguf", Identity: planner.DiskIdentity{Size: 20_700_000_000, SHA256: strings.Repeat("b", 64)}}
	srv.workloads.ObserveDisk(planner.DiskInventory{NodeID: "cache-node", Files: local})
	srv.workloads.ObserveDisk(planner.DiskInventory{NodeID: "source", Sources: []planner.DiskSource{{ID: "nas", Reachable: true, Files: append(append([]planner.DiskFile{}, local[:2]...), qwen)}}})
	response := adminSetupRequest(srv, http.MethodGet, "/admin/api/nodes/cache-node/setup", nil, "")
	if response.Code != http.StatusOK {
		t.Fatalf("GET setup: %d %s", response.Code, response.Body.String())
	}
	var got struct {
		Packs []struct {
			Name   string       `json:"name"`
			Models []setupModel `json:"models"`
		} `json:"available_packs"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	packs := map[string]map[string]setupModel{}
	for _, pack := range got.Packs {
		packs[pack.Name] = map[string]setupModel{}
		for _, model := range pack.Models {
			packs[pack.Name][model.Name] = model
		}
	}
	gemma, ok := packs["llm"]["gemma-4-31b-it"]
	if !ok || !gemma.Present || strings.Join(gemma.AcceleratorIDs, ",") != "gpu10,gpu11" {
		t.Fatalf("directory model missing or not multi-card fit: %+v", gemma)
	}
	if gemma.SizeBytes != 17_600_000_000 {
		t.Fatalf("projector not counted in directory size: %d", gemma.SizeBytes)
	}
	if _, ok := packs["llm"]["qwen3.8-27b-q5_k_m"]; ok {
		t.Fatal("20.7 GB single-file model incorrectly fits the node")
	}
	wantSpeech := map[string]int64{"whisper-large-v3": 4_000_000_000, "parakeet-tdt-0.6b-v3": 2_000_000_000, "cohere-transcribe": 3_000_000_000}
	if len(packs["speech"]) != len(wantSpeech) {
		t.Fatalf("speech models: %+v", packs["speech"])
	}
	for name, size := range wantSpeech {
		model, ok := packs["speech"][name]
		if !ok || model.SizeBytes != size || !model.Present {
			t.Errorf("speech model %s: %+v present=%v size=%d", name, ok, model.Present, model.SizeBytes)
		}
	}
}
