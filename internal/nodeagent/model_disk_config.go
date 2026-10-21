package nodeagent

import (
	"fmt"
	"gopkg.in/yaml.v3"
	"net/url"
	"path/filepath"
	"strings"
)

type ModelSource struct {
	Path            string `yaml:"path"`
	CredentialsFile string `yaml:"credentials_file"`
}

func (c *Config) validateDisk() error {
	if c.DiskReserveBytes < 0 {
		return fmt.Errorf("disk_reserve_bytes must be nonnegative")
	}
	for _, dir := range c.ModelDirectories {
		if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || strings.ContainsAny(dir, "\r\n\x00") {
			return fmt.Errorf("model_directories must be clean absolute paths")
		}
		for _, src := range c.ModelSources {
			if !strings.HasPrefix(src.Path, "smb://") && (diskWithin(dir, src.Path) || diskWithin(src.Path, dir)) {
				return fmt.Errorf("model sources and managed directories must be disjoint")
			}
		}
	}
	for _, src := range c.ModelSources {
		if strings.HasPrefix(src.Path, "smb://") {
			u, e := url.Parse(src.Path)
			if e != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || len(strings.Trim(u.Path, "/")) == 0 || !filepath.IsAbs(src.CredentialsFile) {
				return fmt.Errorf("SMB model source requires a share URL without credentials and an absolute credentials_file")
			}
		} else if !filepath.IsAbs(src.Path) || filepath.Clean(src.Path) != src.Path {
			return fmt.Errorf("model source must be an absolute mount path or smb URL")
		}
	}
	for model, name := range c.ModelFiles {
		if model == "" || filepath.Base(name) != name || name == "." || name == ".." {
			return fmt.Errorf("model_files must map model aliases to base filenames")
		}
	}
	return nil
}

func diskWithin(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

func configuredDiskModelPath(cfg *Config, model string) string {
	d := newModelDisk(cfg)
	for _, dir := range cfg.ModelDirectories {
		for _, f := range d.scan(dir, true) {
			if f.Model == model {
				return f.Path
			}
		}
	}
	return ""
}

func (s *ModelSource) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode {
		return n.Decode(&s.Path)
	}
	type plain ModelSource
	return n.Decode((*plain)(s))
}
