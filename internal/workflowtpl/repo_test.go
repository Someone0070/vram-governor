package workflowtpl

import (
	"path/filepath"
	"testing"
)

// Every shipped template must load, validate and compile with its defaults.
func TestRepoWorkflowTemplatesLoadAndCompile(t *testing.T) {
	registry, err := LoadDir(filepath.Join("..", "..", "configs", "comfy-bootstrap", "workflows"))
	if err != nil {
		t.Fatal(err)
	}
	all := registry.All()
	if len(all) < 10 {
		t.Fatalf("loaded %d templates", len(all))
	}
	for _, tpl := range all {
		params := map[string]any{}
		for _, p := range tpl.Params {
			if !p.Required {
				continue
			}
			switch p.Type {
			case TypeImage, TypeVideo:
				params[p.Name] = "art-test-" + p.Name
			default:
				params[p.Name] = "a test prompt"
			}
		}
		if _, err := tpl.Compile(params); err != nil {
			t.Errorf("%s: %v", tpl.Ref(), err)
		}
	}
}

// Optional media left out: its LoadImage nodes go, links to them are dropped,
// and its "absent" bypasses rewire around the nodes it fed.
func TestOptionalMediaAbsentRemovesAndBypasses(t *testing.T) {
	registry, err := LoadDir(filepath.Join("..", "..", "configs", "comfy-bootstrap", "workflows"))
	if err != nil {
		t.Fatal(err)
	}
	tpl, err := registry.Get("video-ltx25-msr-multishot")
	if err != nil {
		t.Fatal(err)
	}
	out, err := tpl.Compile(map[string]any{"prompt": "Image 1: a fox.", "ref1": "art-1"})
	if err != nil {
		t.Fatal(err)
	}
	for _, gone := range []string{"r2", "r3", "r4", "r5", "395", "s357", "s349"} {
		if _, ok := out.Graph[gone]; ok {
			t.Errorf("node %s should be removed", gone)
		}
	}
	guide := out.Graph["g1"].(map[string]any)["inputs"].(map[string]any)
	if _, ok := guide["pic2"]; ok {
		t.Error("pic2 should be unlinked")
	}
	if fmt := guide["latent"].([]any); fmt[0] != "s356" {
		t.Errorf("main-pass guide latent = %v, want the empty latent s356", fmt)
	}
	if len(out.ArtifactRefs) != 1 {
		t.Errorf("artifact refs = %v", out.ArtifactRefs)
	}
	full, err := tpl.Compile(map[string]any{"prompt": "x", "ref1": "a", "ref2": "b", "background": "c", "start_image": "d"})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := full.Graph["s357"]; !ok || len(full.ArtifactRefs) != 4 {
		t.Errorf("with a start image the in-place nodes stay; refs %v", full.ArtifactRefs)
	}
}
