package workflowtpl

import (
	"fmt"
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

// Any subset of optional images can be left out without leaving half-wired
// nodes: the managed Comfy harness validates the whole graph (2026-11-16,
// ResizeImageMaskNode with no input when start_image was omitted).
func TestOmittedImagesLeaveNoDanglingLinks(t *testing.T) {
	registry, err := LoadDir(filepath.Join("..", "..", "configs", "comfy-bootstrap", "workflows"))
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]map[string]any{
		"video-ltx25-msr-multishot": {"prompt": "x", "ref1": "a", "ref2": "b"},
		"video-minimax-h3-r2v":      {"prompt": "x", "ref1": "a", "ref3": "c"},
	}
	for id, params := range cases {
		tpl, err := registry.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		out, err := tpl.Compile(params)
		if err != nil {
			t.Fatal(err)
		}
		for nodeID, node := range out.Graph {
			for name, input := range node.(map[string]any)["inputs"].(map[string]any) {
				if link, ok := input.([]any); ok && len(link) == 2 {
					if _, exists := out.Graph[link[0].(string)]; !exists {
						t.Errorf("%s: %s.%s links to removed node %v", id, nodeID, name, link[0])
					}
				}
			}
		}
		if _, ok := out.Graph["s351"]; id == "video-ltx25-msr-multishot" && ok {
			t.Errorf("multishot without start_image kept the start-image resize node")
		}
	}
}

// The Qwen-Image 2.1 multi-reference template keeps only the images given:
// a gap (pictures 1 and 3) leaves no LoadImage or encoder link for picture 2.
func TestQwen21EditKeepsOnlyGivenReferences(t *testing.T) {
	registry, err := LoadDir(filepath.Join("..", "..", "configs", "comfy-bootstrap", "workflows"))
	if err != nil {
		t.Fatal(err)
	}
	tpl, err := registry.Get("image-qwen21-edit@1")
	if err != nil {
		t.Fatal(err)
	}
	out, err := tpl.Compile(map[string]any{"image": "art-a", "image_3": "art-c", "prompt": "put picture 1 in picture 3"})
	if err != nil {
		t.Fatal(err)
	}
	enc := out.Graph["4"].(map[string]any)["inputs"].(map[string]any)
	for i := 1; i <= 16; i++ {
		key := fmt.Sprintf("images.image_%d", i)
		_, linked := enc[key]
		_, loader := out.Graph[fmt.Sprint(100+i)]
		if want := i == 1 || i == 3; linked != want || loader != want {
			t.Fatalf("picture %d: linked=%v loader=%v", i, linked, loader)
		}
	}
	if len(out.ArtifactRefs) != 2 {
		t.Fatalf("artifact refs %v", out.ArtifactRefs)
	}
}
