package api

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
	"vram-governor/internal/wsproto"
)

// These files mirror deploy/packs/*/pack.yaml so production binaries retain the
// runtime pack capability contract after the source checkout is removed.
//
//go:embed packdefs/*.yaml
var setupPackFS embed.FS

type nodeSetupPlan struct {
	NodeID        string            `json:"node_id"`
	Key           string            `json:"-"`
	Digest        string            `json:"-"`
	Issuer        string            `json:"-"`
	Packs         []setupPackChoice `json:"packs"`
	InstallPacks  []setupPackChoice `json:"-"`
	SyncCommandID string            `json:"sync_command_id,omitempty"`
	CreatedAt     time.Time         `json:"created_at"`
	StartedAt     time.Time         `json:"started_at"`
	FinishedAt    *time.Time        `json:"finished_at,omitempty"`
	Error         string            `json:"error,omitempty"`
}
type setupPackChoice struct {
	Name   string   `json:"name"`
	Models []string `json:"models"`
}
type setupPlanBody struct {
	Packs        []setupPackChoice `json:"packs"`
	InstallPacks []setupPackChoice `json:"install_packs,omitempty"`
}

func decodeSetupPlanBody(raw []byte) (setupPlanBody, error) {
	var body setupPlanBody
	if err := json.Unmarshal(raw, &body); err == nil && body.Packs != nil {
		return body, nil
	}
	if err := json.Unmarshal(raw, &body.Packs); err != nil {
		return setupPlanBody{}, err
	}
	body.InstallPacks = append([]setupPackChoice(nil), body.Packs...)
	return body, nil
}

type setupPackDefinition struct {
	Name               string            `yaml:"name"`
	RequiredGPUVendors []string          `yaml:"required_gpu_vendors"`
	ModelDirs          map[string]string `yaml:"model_dirs"`
	Status             string            `yaml:"status"`
}
type setupModel struct {
	Name               string   `json:"name"`
	SizeBytes          int64    `json:"size_bytes"`
	EstimatedVRAMBytes int64    `json:"estimated_vram_bytes"`
	FitMethod          string   `json:"fit_method"`
	AcceleratorIDs     []string `json:"accelerator_ids"`
	Present            bool     `json:"present"`
}

func readSetupPackDefinitions() []setupPackDefinition {
	entries, err := setupPackFS.ReadDir("packdefs")
	if err != nil {
		return nil
	}
	var out []setupPackDefinition
	for _, entry := range entries {
		b, err := setupPackFS.ReadFile(path.Join("packdefs", entry.Name()))
		if err != nil {
			continue
		}
		var p setupPackDefinition
		if yaml.Unmarshal(b, &p) == nil && p.Name != "" && p.Status != "not_implemented" {
			out = append(out, p)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (s *Server) setupModelCatalog(ctx context.Context, inventories []planner.DiskInventory) map[string]setupModel {
	fileSizes := map[string]int64{}
	projectors := []planner.DiskFile{}
	directoryModels := setupDirectoryModelIDs()
	directoryNames := map[string]bool{}
	for _, inv := range inventories {
		addInventorySizes(fileSizes, inv.Files, directoryModels, &projectors)
		for _, file := range inv.Files {
			if file.ModelPath != "" {
				directoryNames[setupInventoryModel(file, directoryModels)] = true
			}
		}
		for _, source := range inv.Sources {
			if source.Reachable {
				addInventorySizes(fileSizes, source.Files, directoryModels, &projectors)
				for _, file := range source.Files {
					if file.ModelPath != "" {
						directoryNames[setupInventoryModel(file, directoryModels)] = true
					}
				}
			}
		}
	}
	for _, projector := range projectors {
		if parent := setupProjectorParent(projector, fileSizes); parent != "" {
			fileSizes[parent] += projector.Identity.Size
		}
	}
	measured := map[string]int64{}
	if backing, ok := s.workloadStore.(store.CapabilityStore); ok {
		_ = store.WalkCapability(ctx, backing, store.CapabilityQuery{Kind: "load"}, func(record capability.Record) {
			if record.Load == nil || record.Load.Outcome != "loaded" || record.Load.MemoryIncomplete {
				return
			}
			var total float64
			for _, buffers := range record.Load.Buffers {
				total += buffers.Model
			}
			if total > 0 && !math.IsInf(total, 0) && !math.IsNaN(total) {
				bytes := int64(math.Ceil(total * 1024 * 1024))
				if bytes > measured[record.Load.Model] {
					measured[record.Load.Model] = bytes
				}
			}
		})
	}
	out := map[string]setupModel{}
	for name, size := range fileSizes {
		weight, method := measured[name], "measured_weights"
		if weight <= 0 {
			weight, method = size+size/5, "file_size_estimate"
			if directoryNames[name] {
				weight, method = size+size/10, "directory_size_estimate"
			}
		}
		out[name] = setupModel{Name: name, SizeBytes: size, EstimatedVRAMBytes: weight, FitMethod: method}
	}
	return out
}

func addInventorySizes(sizes map[string]int64, files []planner.DiskFile, dirs map[string]string, projectors *[]planner.DiskFile) {
	batch := map[string]int64{}
	for _, file := range files {
		if file.ModelPath == "" && isSetupProjector(file) {
			*projectors = append(*projectors, file)
			continue
		}
		if name := setupInventoryModel(file, dirs); name != "" {
			batch[name] += file.Identity.Size
		}
	}
	for name, size := range batch {
		if size > sizes[name] {
			sizes[name] = size
		}
	}
}

func setupDirectoryModelIDs() map[string]string {
	out := map[string]string{}
	for _, pack := range readSetupPackDefinitions() {
		for model, dir := range pack.ModelDirs {
			out[dir] = model
		}
	}
	return out
}

func setupInventoryModel(file planner.DiskFile, dirs map[string]string) string {
	if file.ModelPath != "" {
		name := filepath.Base(file.ModelPath)
		if mapped := dirs[name]; mapped != "" {
			return mapped
		}
		return name
	}
	return file.Model
}

const setupPerCardReserveBytes int64 = 512 << 20
const setupMinimumKVComputeBytes int64 = 1 << 30

func modelCardSet(node *domain.Node, size int64) ([]string, bool) {
	if size <= 0 || len(node.Accelerators) == 0 {
		return nil, false
	}
	cards := append([]domain.Accelerator(nil), node.Accelerators...)
	sort.Slice(cards, func(i, j int) bool { return cards[i].VRAMTotalMB > cards[j].VRAMTotalMB })
	count := node.MaxAcceleratorsPerWorkload
	if count <= 0 {
		count = len(cards)
	}
	if count > len(cards) {
		count = len(cards)
	}
	for n := 1; n <= count; n++ {
		var capacity int64
		ids := make([]string, 0, n)
		for _, card := range cards[:n] {
			if card.VRAMTotalMB > 0 {
				capacity += card.VRAMTotalMB*1024*1024 - setupPerCardReserveBytes
				ids = append(ids, card.ID)
			}
		}
		if len(ids) == n && capacity >= size+setupMinimumKVComputeBytes {
			sort.Strings(ids)
			return ids, true
		}
	}
	return nil, false
}

func isSetupProjector(file planner.DiskFile) bool {
	name := strings.ToLower(file.Model + " " + filepath.Base(file.Path))
	return strings.Contains(name, "mmproj")
}

func setupProjectorParent(projector planner.DiskFile, models map[string]int64) string {
	name := strings.ToLower(projector.Model)
	if name == "" {
		name = strings.ToLower(strings.TrimSuffix(filepath.Base(projector.Path), filepath.Ext(projector.Path)))
	}
	name = strings.Trim(name, "-_ .")
	name = strings.ReplaceAll(name, "mmproj", "")
	name = strings.Trim(name, "-_ .")
	best := ""
	for model := range models {
		candidate := strings.ToLower(model)
		if candidate != "" && strings.Contains(name, candidate) && len(candidate) > len(best) {
			best = candidate
		}
	}
	return best
}

func (s *Server) setupServedModels() map[string]map[string]bool {
	served := map[string]map[string]bool{"llm": {}, "speech": {}}
	if s.workloads == nil {
		return served
	}
	for _, target := range s.workloads.Targets() {
		pack := ""
		adapter := strings.ToLower(target.Adapter)
		switch {
		case adapter == "speech":
			pack = "speech"
		case adapter == "llm" || strings.Contains(adapter, "llama"):
			pack = "llm"
		}
		for _, model := range target.Models {
			if model != "" && model != "*" && pack != "" {
				served[pack][model] = true
			}
		}
		for model := range target.ModelPools {
			if pack != "" && model != "" {
				served[pack][model] = true
			}
		}
	}
	return served
}

func setupPresentModels(inventories []planner.DiskInventory, nodeID string) map[string]bool {
	present := map[string]bool{}
	dirs := setupDirectoryModelIDs()
	if inv, ok := inventoryFor(inventories, nodeID); ok {
		for _, file := range inv.Files {
			if model := setupInventoryModel(file, dirs); model != "" && (file.ModelPath != "" || !isSetupProjector(file)) {
				present[model] = true
			}
		}
	}
	return present
}

func setupFetches(nodeID string, packs []setupPackChoice, inventories []planner.DiskInventory) ([]planner.DiskFetch, error) {
	present := map[string]bool{}
	directoryIDs := setupDirectoryModelIDs()
	var targetDirectories []planner.DiskDirectory
	if inv, ok := inventoryFor(inventories, nodeID); ok {
		for _, f := range inv.Files {
			present[setupInventoryModel(f, directoryIDs)] = true
		}
		for _, d := range inv.Directories {
			if !d.InventoryOnly && d.Path != "" {
				targetDirectories = append(targetDirectories, d)
			}
		}
	}
	type sourceFile struct {
		id    string
		files []planner.DiskFile
	}
	sources := map[string]sourceFile{}
	for _, inv := range inventories {
		for _, src := range inv.Sources {
			if !src.Reachable {
				continue
			}
			groups := map[string][]planner.DiskFile{}
			for _, f := range src.Files {
				if name := setupInventoryModel(f, directoryIDs); name != "" {
					groups[name] = append(groups[name], f)
				}
			}
			for model, files := range groups {
				var size int64
				for _, f := range files {
					size += f.Identity.Size
				}
				var oldSize int64
				for _, f := range sources[model].files {
					oldSize += f.Identity.Size
				}
				if oldSize == 0 || size > oldSize {
					sources[model] = sourceFile{id: src.ID, files: files}
				}
			}
		}
	}
	needed := map[string]bool{}
	for _, pack := range packs {
		for _, model := range pack.Models {
			if !present[model] {
				needed[model] = true
			}
		}
	}
	out := make([]planner.DiskFetch, 0, len(needed))
	neededBytes := int64(0)
	for model := range needed {
		source, ok := sources[model]
		if !ok || len(source.files) == 0 || source.id == "" {
			return nil, fmt.Errorf("model %q has no reachable configured disk source", model)
		}
		first := source.files[0]
		if first.ModelPath != "" {
			fetch := planner.DiskFetch{NodeID: nodeID, Model: model, SourceID: source.id, SourcePath: first.ModelPath, Name: filepath.Base(first.ModelPath)}
			for _, file := range source.files {
				rel, err := filepath.Rel(first.ModelPath, file.Path)
				if err != nil || filepath.IsAbs(rel) || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
					return nil, fmt.Errorf("invalid model directory inventory")
				}
				fetch.Files = append(fetch.Files, planner.DiskFetchFile{Path: filepath.ToSlash(rel), Identity: file.Identity})
				neededBytes += file.Identity.Size
			}
			for _, pack := range readSetupPackDefinitions() {
				if dir := pack.ModelDirs[model]; dir != "" {
					fetch.Name = dir
				}
			}
			out = append(out, fetch)
		} else {
			neededBytes += first.Identity.Size
			out = append(out, planner.DiskFetch{NodeID: nodeID, Model: model, SourceID: source.id, SourcePath: first.Path, Name: filepath.Base(first.Path), Identity: first.Identity})
		}
	}
	if len(needed) > 0 {
		targetDir := ""
		for _, d := range targetDirectories {
			if d.FreeBytes-d.ReserveBytes >= neededBytes && d.FreeBytes-d.ReserveBytes > 0 {
				targetDir = d.Path
				break
			}
		}
		if targetDir == "" {
			return nil, fmt.Errorf("node has no writable model directory with enough free space")
		}
		for i := range out {
			out[i].Directory = targetDir
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Model < out[j].Model })
	return out, nil
}

func (s *Server) queueSetupSync(ctx context.Context, plan *nodeSetupPlan, node *domain.Node, fetches []planner.DiskFetch) error {
	desired := wsproto.DiskSync{Fetches: fetches, LeaseSeconds: 300, Demand: []string{}}
	args := map[string]any{}
	b, _ := json.Marshal(desired)
	_ = json.Unmarshal(b, &args)
	cmd := &domain.NodeCommand{ID: newCommandID(), IdempotencyKey: plan.Key + ":disk-sync", NodeID: node.ID, Command: "disk_sync", Args: args, IssuedBy: plan.Issuer, Status: domain.NodeCommandQueued, CreatedAt: plan.CreatedAt, UpdatedAt: plan.CreatedAt, ExpiresAt: plan.CreatedAt.Add(10 * time.Minute)}
	wire := nodeCommandPayload(cmd)
	sig, err := wsproto.SignCommand(wire, s.commandSecret)
	if err != nil {
		return err
	}
	cmd.Signature = sig
	stored, created, err := s.workloadStore.CreateNodeCommand(ctx, cmd)
	if err != nil {
		return err
	}
	if !created && !nodeCommandReplayMatches(stored, node.ID, "disk_sync", args) {
		return store.ErrNodeCommandConflict
	}
	plan.SyncCommandID = stored.ID
	if !stored.Uncertain {
		_ = s.sendNodeCommand(ctx, stored)
	}
	_ = created
	return nil
}

func (s *Server) handleNodeSetup(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	nodeID := r.PathValue("id")
	node, err := s.nodes.GetNode(r.Context(), nodeID)
	if err != nil {
		if err == store.ErrNotFound {
			writeJSON(w, 404, map[string]string{"error": "node not found"})
		} else {
			writeJSON(w, 503, map[string]string{"error": "node inventory unavailable"})
		}
		return
	}
	var inventories []planner.DiskInventory
	if s.workloads != nil {
		inventories = s.workloads.DiskInventories()
	}
	byNode := map[string]planner.DiskInventory{}
	for _, inv := range inventories {
		byNode[inv.NodeID] = inv
	}
	vendors := map[string]bool{}
	for _, card := range node.Accelerators {
		vendors[strings.ToLower(card.Vendor)] = true
	}
	catalog := s.setupModelCatalog(r.Context(), inventories)
	served := s.setupServedModels()
	present := setupPresentModels(inventories, nodeID)
	packs := []map[string]any{}
	for _, def := range readSetupPackDefinitions() {
		matches := len(def.RequiredGPUVendors) == 0
		for _, vendor := range def.RequiredGPUVendors {
			if vendors[strings.ToLower(vendor)] {
				matches = true
			}
		}
		if !matches {
			continue
		}
		models := []setupModel{}
		for name, model := range catalog {
			if !served[def.Name][name] {
				continue
			}
			if ids, fits := modelCardSet(node, model.EstimatedVRAMBytes); fits {
				model.AcceleratorIDs = ids
				model.Present = present[name]
				models = append(models, model)
			}
		}
		sort.Slice(models, func(i, j int) bool { return models[i].Name < models[j].Name })
		packs = append(packs, map[string]any{"name": def.Name, "models": models})
	}
	var savedPlans []*store.NodeSetupPlan
	if backing, ok := s.workloadStore.(store.NodeSetupPlanStore); ok {
		var listErr error
		savedPlans, listErr = backing.ListNodeSetupPlans(r.Context(), nodeID, 6)
		if listErr != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "setup plan store unavailable"})
			return
		}
	}
	var plan *nodeSetupPlan
	if len(savedPlans) > 0 {
		saved := savedPlans[0]
		body, decodeErr := decodeSetupPlanBody(saved.Body)
		if decodeErr == nil {
			plan = &nodeSetupPlan{NodeID: saved.NodeID, Key: saved.IdempotencyKey, Digest: saved.RequestDigest, Issuer: saved.Issuer, Packs: body.Packs, InstallPacks: body.InstallPacks, CreatedAt: saved.CreatedAt, StartedAt: saved.CreatedAt}
			s.nodeSetupMu.Lock()
			s.nodeSetupPlans[nodeID] = plan
			s.nodeSetupMu.Unlock()
		}
	}
	progress := map[string]any{"status": node.SetupStatus, "packs": []any{}}
	if plan != nil {
		progress = s.nodeSetupProgress(r.Context(), node, plan, byNode[nodeID], true)
	}
	needsSetup := node.SetupStatus == "needs_setup" || plan != nil
	if progress["status"] == "complete" {
		needsSetup = false
	}
	history := make([]map[string]any, 0, max(0, len(savedPlans)-1))
	if len(savedPlans) > 1 {
		for _, saved := range savedPlans[1:] {
			body, _ := decodeSetupPlanBody(saved.Body)
			prior := &nodeSetupPlan{NodeID: saved.NodeID, Key: saved.IdempotencyKey, Issuer: saved.Issuer, Packs: body.Packs, InstallPacks: body.InstallPacks, CreatedAt: saved.CreatedAt, StartedAt: saved.CreatedAt}
			p := s.nodeSetupProgress(r.Context(), node, prior, byNode[nodeID], false)
			history = append(history, map[string]any{"id": saved.IdempotencyKey, "status": p["status"], "chosen_packs": body.Packs, "chosen_models": p["chosen_models"], "started_at": saved.CreatedAt, "finished_at": p["finished_at"], "error": p["error"]})
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"node_id": nodeID, "needs_setup": needsSetup, "available_packs": packs, "progress": progress, "history": history})
}

func (s *Server) handleSubmitNodeSetup(w http.ResponseWriter, r *http.Request) {
	principal, ok := s.requireAdmin(w, r)
	if !ok {
		return
	}
	if len(s.commandSecret) < 16 {
		writeJSON(w, 503, map[string]string{"error": "node command signing is not configured"})
		return
	}
	nodeID := r.PathValue("id")
	node, err := s.nodes.GetNode(r.Context(), nodeID)
	if err != nil {
		if err == store.ErrNotFound {
			writeJSON(w, 404, map[string]string{"error": "node not found"})
		} else {
			writeJSON(w, 503, map[string]string{"error": "node inventory unavailable"})
		}
		return
	}
	var body struct {
		Packs []setupPackChoice `json:"packs"`
	}
	if err := decodeJSONLimit(r, &body, 64<<10); err != nil || len(body.Packs) == 0 {
		writeJSON(w, 400, map[string]string{"error": "packs are required"})
		return
	}
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" || len(key) > 200 {
		writeJSON(w, 400, map[string]string{"error": "Idempotency-Key is required"})
		return
	}
	for i := range body.Packs {
		body.Packs[i].Name = strings.TrimSpace(body.Packs[i].Name)
		for j := range body.Packs[i].Models {
			body.Packs[i].Models[j] = strings.TrimSpace(body.Packs[i].Models[j])
		}
		sort.Strings(body.Packs[i].Models)
	}
	sort.Slice(body.Packs, func(i, j int) bool { return body.Packs[i].Name < body.Packs[j].Name })
	canonical, _ := json.Marshal(body.Packs)
	sum := sha256.Sum256(canonical)
	digest := hex.EncodeToString(sum[:])
	s.nodeSetupSubmitMu.Lock()
	defer s.nodeSetupSubmitMu.Unlock()
	backing, durable := s.workloadStore.(store.NodeSetupPlanStore)
	var priorPlans []*store.NodeSetupPlan
	if durable {
		priorPlans, err = backing.ListNodeSetupPlans(r.Context(), nodeID, 500)
		if err != nil {
			writeJSON(w, 503, map[string]string{"error": "setup plan store unavailable"})
			return
		}
	}
	for _, prior := range priorPlans {
		if prior.IdempotencyKey == key {
			if prior.RequestDigest != digest {
				writeJSON(w, 409, map[string]string{"error": "idempotency key conflicts with a different setup"})
				return
			}
			writeJSON(w, http.StatusAccepted, map[string]any{"status": "accepted", "node_id": nodeID, "setup_id": key})
			return
		}
	}
	if len(priorPlans) > 0 {
		latest := priorPlans[0]
		body, _ := decodeSetupPlanBody(latest.Body)
		active := &nodeSetupPlan{NodeID: latest.NodeID, Key: latest.IdempotencyKey, Issuer: latest.Issuer, Packs: body.Packs, InstallPacks: body.InstallPacks, CreatedAt: latest.CreatedAt, StartedAt: latest.CreatedAt}
		state := s.nodeSetupProgress(r.Context(), node, active, inventoryFrom(s.workloads, nodeID), false)
		if setupRunActive(state["status"]) {
			writeJSON(w, 409, map[string]any{"error": "a setup run is already running", "setup_id": latest.IdempotencyKey})
			return
		}
	}
	inventories := []planner.DiskInventory{}
	if s.workloads != nil {
		inventories = s.workloads.DiskInventories()
	}
	catalog := s.setupModelCatalog(r.Context(), inventories)
	served := s.setupServedModels()
	valid := map[string]setupPackDefinition{}
	vendors := map[string]bool{}
	for _, card := range node.Accelerators {
		vendors[strings.ToLower(card.Vendor)] = true
	}
	for _, def := range readSetupPackDefinitions() {
		match := len(def.RequiredGPUVendors) == 0
		for _, vendor := range def.RequiredGPUVendors {
			if vendors[strings.ToLower(vendor)] {
				match = true
			}
		}
		if match {
			valid[def.Name] = def
		}
	}
	seenPack := map[string]bool{}
	for i := range body.Packs {
		choice := &body.Packs[i]
		choice.Name = strings.TrimSpace(choice.Name)
		if _, ok := valid[choice.Name]; !ok || seenPack[choice.Name] {
			writeJSON(w, 400, map[string]string{"error": "unknown or GPU-incompatible pack"})
			return
		}
		seenPack[choice.Name] = true
		modelSeen := map[string]bool{}
		for _, model := range choice.Models {
			if strings.TrimSpace(model) == "" || modelSeen[model] || catalog[model].SizeBytes <= 0 || !served[choice.Name][model] {
				writeJSON(w, 400, map[string]string{"error": "selected model is unavailable or does not fit"})
				return
			}
			if _, fits := modelCardSet(node, catalog[model].EstimatedVRAMBytes); !fits {
				writeJSON(w, 400, map[string]string{"error": "selected model is unavailable or does not fit"})
				return
			}
			modelSeen[model] = true
		}
		sort.Strings(choice.Models)
	}
	fetches, fetchErr := setupFetches(nodeID, body.Packs, inventories)
	if fetchErr != nil {
		writeJSON(w, 409, map[string]string{"error": fetchErr.Error()})
		return
	}
	installPacks := append([]setupPackChoice(nil), body.Packs...)
	for i := range installPacks {
		installPacks[i].Models = append([]string(nil), body.Packs[i].Models...)
	}
	// A later setup can only reconfigure packs that are already installed. Keep
	// their existing model selections in the install command while preserving
	// the requested models as the durable run's chosen models.
	if len(priorPlans) > 0 {
		commands, _ := s.workloadStore.ListNodeCommands(r.Context(), nodeID, 500)
		installed := map[string]*domain.NodeCommand{}
		for _, command := range commands {
			if command.Command == "install_pack" {
				pack, _ := command.Args["pack"].(string)
				if pack != "" && installed[pack] == nil {
					installed[pack] = command
				}
			}
		}
		for i := range installPacks {
			old := installed[installPacks[i].Name]
			if old == nil || old.Status != domain.NodeCommandSucceeded {
				writeJSON(w, 400, map[string]string{"error": "setup runs may only add models to installed packs"})
				return
			}
			var existing []string
			if raw, ok := old.Args["models"]; ok {
				b, _ := json.Marshal(raw)
				_ = json.Unmarshal(b, &existing)
			}
			set := map[string]bool{}
			for _, model := range existing {
				set[model] = true
			}
			for _, model := range installPacks[i].Models {
				set[model] = true
			}
			installPacks[i].Models = installPacks[i].Models[:0]
			for model := range set {
				installPacks[i].Models = append(installPacks[i].Models, model)
			}
			sort.Strings(installPacks[i].Models)
		}
	}
	canonical, _ = json.Marshal(setupPlanBody{Packs: body.Packs, InstallPacks: installPacks})
	plan := &nodeSetupPlan{NodeID: nodeID, Key: key, Digest: digest, Issuer: principal.ID, Packs: body.Packs, InstallPacks: installPacks, CreatedAt: time.Now().UTC(), StartedAt: time.Now().UTC()}
	if durable {
		saved, created, saveErr := backing.CreateNodeSetupPlan(r.Context(), &store.NodeSetupPlan{NodeID: nodeID, IdempotencyKey: key, RequestDigest: digest, Issuer: principal.ID, Body: canonical, CreatedAt: plan.CreatedAt})
		if saveErr != nil {
			writeJSON(w, 503, map[string]string{"error": "setup plan could not be stored"})
			return
		}
		if !created {
			if saved.RequestDigest != digest {
				writeJSON(w, 409, map[string]string{"error": "idempotency key conflicts with a different setup"})
				return
			}
			plan.CreatedAt = saved.CreatedAt
			plan.Issuer = saved.Issuer
		}
	}
	s.nodeSetupMu.Lock()
	s.nodeSetupPlans[nodeID] = plan
	s.nodeSetupMu.Unlock()
	if len(fetches) > 0 {
		if err := s.queueSetupSync(r.Context(), plan, node, fetches); err != nil {
			writeJSON(w, 500, map[string]string{"error": "could not queue model sync"})
			return
		}
	}
	if len(fetches) == 0 {
		s.queueSetupInstalls(r.Context(), principal.ID, node, plan)
	}
	fresh, _ := s.nodes.GetNode(r.Context(), nodeID)
	fresh.SetupStatus = "setting_up"
	_, _ = s.nodes.UpsertNode(r.Context(), fresh)
	writeJSON(w, 202, map[string]any{"status": "accepted", "node_id": nodeID, "setup_id": key, "sync_command_id": plan.SyncCommandID})
}

func setupRunActive(status any) bool {
	return status == "syncing_models" || status == "installing_packs" || status == "setting_up"
}

func inventoryFrom(manager interface {
	DiskInventories() []planner.DiskInventory
}, nodeID string) planner.DiskInventory {
	if manager != nil {
		if inv, ok := inventoryFor(manager.DiskInventories(), nodeID); ok {
			return inv
		}
	}
	return planner.DiskInventory{}
}

func inventoryFor(inventories []planner.DiskInventory, node string) (planner.DiskInventory, bool) {
	for _, inv := range inventories {
		if inv.NodeID == node {
			return inv, true
		}
	}
	return planner.DiskInventory{}, false
}

func (s *Server) queueSetupInstalls(ctx context.Context, issuer string, node *domain.Node, plan *nodeSetupPlan) {
	packs := plan.InstallPacks
	if packs == nil {
		packs = plan.Packs
	}
	for _, choice := range packs {
		args := map[string]any{"pack": choice.Name, "models": choice.Models}
		cmd := &domain.NodeCommand{ID: newCommandID(), IdempotencyKey: plan.Key + ":install:" + choice.Name, NodeID: node.ID, Command: "install_pack", Args: args, IssuedBy: issuer, Status: domain.NodeCommandQueued, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(), ExpiresAt: time.Now().UTC().Add(10 * time.Minute)}
		wire := nodeCommandPayload(cmd)
		cmd.Signature, _ = wsproto.SignCommand(wire, s.commandSecret)
		stored, created, err := s.workloadStore.CreateNodeCommand(ctx, cmd)
		if err == nil && created {
			s.appendNodeCommandAudit(ctx, issuer, stored, "node.setup.install.queued", "info")
			_ = s.sendNodeCommand(ctx, stored)
		}
	}
}

func (s *Server) nodeSetupProgress(ctx context.Context, node *domain.Node, plan *nodeSetupPlan, inventory planner.DiskInventory, reconcile bool) map[string]any {
	missing := []string{}
	present := map[string]bool{}
	dirs := setupDirectoryModelIDs()
	for _, f := range inventory.Files {
		if model := setupInventoryModel(f, dirs); model != "" {
			present[model] = true
		}
	}
	for _, p := range plan.Packs {
		for _, m := range p.Models {
			if !present[m] {
				missing = append(missing, m)
			}
		}
	}
	sort.Strings(missing)
	commands, _ := s.workloadStore.ListNodeCommands(ctx, node.ID, 500)
	var syncProgress any
	for _, c := range commands {
		if c.IdempotencyKey == plan.Key+":disk-sync" {
			syncProgress = c
			break
		}
	}
	var syncError string
	if reconcile && len(missing) > 0 && syncProgress == nil && s.workloads != nil {
		fetches, err := setupFetches(node.ID, plan.Packs, s.workloads.DiskInventories())
		if err != nil {
			syncError = err.Error()
		} else if len(fetches) > 0 {
			if err := s.queueSetupSync(ctx, plan, node, fetches); err != nil {
				syncError = "model sync could not be queued"
			}
		}
	}
	if reconcile && len(missing) == 0 {
		commands, _ = s.workloadStore.ListNodeCommands(ctx, node.ID, 500)
		hasInstall := false
		for _, c := range commands {
			if strings.HasPrefix(c.IdempotencyKey, plan.Key+":install:") {
				hasInstall = true
			}
		}
		if !hasInstall {
			s.queueSetupInstalls(ctx, plan.Issuer, node, plan)
		}
	}
	commands, _ = s.workloadStore.ListNodeCommands(ctx, node.ID, 500)
	syncProgress = nil
	installs := []domain.NodeCommand{}
	for _, c := range commands {
		if c.IdempotencyKey == plan.Key+":disk-sync" {
			syncProgress = c
		}
		if strings.HasPrefix(c.IdempotencyKey, plan.Key+":install:") {
			installs = append(installs, *c)
		}
	}
	status := "syncing_models"
	if len(missing) == 0 {
		status = "installing_packs"
	}
	failed := false
	var finished *time.Time
	started := plan.CreatedAt
	for _, command := range installs {
		if command.CreatedAt.Before(started) || started.IsZero() {
			started = command.CreatedAt
		}
		if command.Status == domain.NodeCommandFailed || command.Status == domain.NodeCommandExpired {
			failed = true
		}
		if command.CompletedAt != nil && (finished == nil || command.CompletedAt.After(*finished)) {
			value := *command.CompletedAt
			finished = &value
		}
	}
	if value, ok := syncProgress.(*domain.NodeCommand); ok {
		if value.CompletedAt != nil && (finished == nil || value.CompletedAt.After(*finished)) {
			done := *value.CompletedAt
			finished = &done
		}
		if value.Status == domain.NodeCommandFailed || value.Status == domain.NodeCommandExpired {
			failed = true
			if value.Error != "" {
				syncError = value.Error
			}
		}
		if value.CreatedAt.Before(started) || started.IsZero() {
			started = value.CreatedAt
		}
	}
	selectedForCopy := map[string]bool{}
	for _, choice := range plan.Packs {
		for _, model := range choice.Models {
			selectedForCopy[model] = true
		}
	}
	for _, copy := range inventory.Copies {
		if selectedForCopy[copy.Fetch.Model] && copy.State == "failed" {
			failed = true
			if syncError == "" {
				syncError = copy.Error
			}
		}
	}
	if len(installs) > 0 {
		allDone := true
		for _, c := range installs {
			if c.Status != domain.NodeCommandSucceeded {
				allDone = false
			}
		}
		if allDone {
			status = "complete"
		}
	}
	if failed {
		status = "sync_error"
	}
	if syncError != "" {
		status = "sync_error"
	}
	if status != "complete" && status != "sync_error" {
		finished = nil
	}
	if status == "complete" && finished == nil {
		now := time.Now().UTC()
		finished = &now
	}
	if status == "sync_error" && syncError == "" {
		for _, command := range installs {
			if command.Error != "" {
				syncError = command.Error
				break
			}
		}
	}
	copyStates := []map[string]any{}
	packStates := []map[string]any{}
	installByPack := map[string]domain.NodeCommand{}
	for _, command := range installs {
		pack, _ := command.Args["pack"].(string)
		if pack != "" {
			installByPack[pack] = command
			packStates = append(packStates, map[string]any{"pack": pack, "state": command.Status, "command_id": command.ID, "error": command.Error})
		}
	}
	for _, choice := range plan.Packs {
		if _, ok := installByPack[choice.Name]; !ok {
			packStates = append(packStates, map[string]any{"pack": choice.Name, "state": "pending"})
		}
	}
	sort.Slice(packStates, func(i, j int) bool { return packStates[i]["pack"].(string) < packStates[j]["pack"].(string) })
	copyByModel := map[string]planner.DiskCopy{}
	for _, copy := range inventory.Copies {
		copyByModel[copy.Fetch.Model] = copy
	}
	copyCatalog := s.setupModelCatalog(ctx, []planner.DiskInventory{inventory})
	chosenModels := map[string]bool{}
	for _, choice := range plan.Packs {
		for _, model := range choice.Models {
			chosenModels[model] = true
		}
	}
	for model := range chosenModels {
		copy, copying := copyByModel[model]
		state, done, total := "pending", int64(0), int64(0)
		if catalogModel := copyCatalog[model]; catalogModel.SizeBytes > 0 {
			total = catalogModel.SizeBytes
		}
		if copying {
			state, done = copy.State, copy.Bytes
			total = copy.Fetch.Identity.Size
			for _, file := range copy.Fetch.Files {
				total += file.Identity.Size
			}
		}
		if present[model] {
			state = "complete"
			done = total
		}
		percent := 0.0
		if total > 0 {
			percent = math.Min(100, float64(done)*100/float64(total))
		}
		if state == "complete" {
			percent = 100
		}
		copyStates = append(copyStates, map[string]any{"model": model, "state": state, "bytes_done": done, "bytes_total": total, "percent": percent})
	}
	sort.Slice(copyStates, func(i, j int) bool { return copyStates[i]["model"].(string) < copyStates[j]["model"].(string) })
	chosenPacks := append([]setupPackChoice(nil), plan.Packs...)
	return map[string]any{"status": status, "missing_models": missing, "disk_sync": syncProgress, "install_commands": installs, "pack_installs": packStates, "error": syncError, "id": plan.Key, "setup_id": plan.Key, "chosen_packs": chosenPacks, "chosen_models": sortedModelSet(chosenModels), "model_copies": copyStates, "started_at": started, "finished_at": finished}
}

func sortedModelSet(values map[string]bool) []string {
	out := make([]string, 0, len(values))
	for value := range values {
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}
