package packdefs

import (
	"embed"
	"path"

	"gopkg.in/yaml.v3"
)

//go:embed *.yaml
var definitions embed.FS

type packDefinition struct {
	ModelDirs map[string]string `yaml:"model_dirs"`
}

// ModelIDsByDirectory maps configured on-disk directory names to public model ids.
func ModelIDsByDirectory() map[string]string {
	out := map[string]string{}
	data, err := definitions.ReadFile(path.Join("speech.yaml"))
	if err != nil {
		return out
	}
	var pack packDefinition
	if yaml.Unmarshal(data, &pack) != nil {
		return out
	}
	for id, dir := range pack.ModelDirs {
		out[dir] = id
	}
	return out
}
