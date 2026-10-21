package workloads

import (
	"os/exec"
	"path/filepath"
	"testing"
)

func TestPrefixPresetMeasuredSettings(t *testing.T) {
	python, err := exec.LookPath("python")
	if err != nil {
		python, err = exec.LookPath("python3")
	}
	if err != nil {
		t.Skip("Python required for preset generation test")
	}
	script := `
import ast, json, types
source = open("deploy/llama-placement/vram-llama-placement", encoding="utf-8").read()
tree = ast.parse(source)
function = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "measured_prefix_settings")
namespace = dict(json=json, os=types.SimpleNamespace(path=types.SimpleNamespace(realpath=lambda p:p), stat=lambda p:types.SimpleNamespace(st_size=1, st_mtime_ns=1)),
    subprocess=types.SimpleNamespace(run=lambda *a, **kw:types.SimpleNamespace(stdout="build",stderr="")),
    SERVER="server", RESERVE_MIB=512)
exec(compile(ast.Module(body=[function], type_ignores=[]), "preset", "exec"), namespace)
namespace["read_gguf_metadata"] = lambda p: {"general.architecture":"swa", "swa.attention.sliding_window":1024}
namespace["job_sizes"] = lambda: {}
records = {}
namespace["load_calibration"] = lambda: records
namespace["save_calibration"] = lambda values: None
def measure(path, preset, options, memory, capacities, reuse_probe):
    assert capacities["gpu"] == 19488
    memory["gpu"] = {"KV":1000}
    full = preset.get("swa-full") == "1"
    checkpoints = "ctx-checkpoints" in preset
    reuse_probe["result"].update(prompt_ms=10 if full else 20 if checkpoints else 50, cached_tokens=600, prompt_tokens=1000)
    return not (full and reject_full)
namespace["loads_on_gpus"] = measure
placed = {"ctx-size":"4096","parallel":"1","device":"gpu"}
choose = namespace["measured_prefix_settings"]
reject_full = False
flags = choose("m","path",placed,{},[("gpu",20000)])
assert flags.get("swa-full") == "1", flags
assert flags.get("checkpoint-min-step") == "0", flags
assert choose("m","path",placed,{},[("gpu",20000)],allow_probe=False) == flags
records.clear()
reject_full = True
flags = choose("m","path",placed,{},[("gpu",20000)])
assert flags.get("ctx-checkpoints") == "8" and "swa-full" not in flags, flags
records.clear()
namespace["loads_on_gpus"] = lambda *a, **kw:False
assert choose("m","path",placed,{},[("gpu",20000)]) == {}
assert choose("m","path",placed,{"swa-full":"0"},[("gpu",20000)]) == {}
`
	cmd := exec.Command(python, "-c", script)
	cmd.Dir = filepath.Join("..", "..")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("preset measurement oracle: %v\n%s", err, out)
	}
}
