package edge

import (
	"fmt"
	"gopkg.in/yaml.v3"
	"os"
)

type Config struct {
	ListenAddr      string `yaml:"listen_addr"`
	TLSCertFile     string `yaml:"tls_cert_file"`
	TLSKeyFile      string `yaml:"tls_key_file"`
	CoreSocketPath  string `yaml:"core_socket_path"`
	MaxHeldRequests int    `yaml:"max_held_requests"`
	MaxBodyBytes    int64  `yaml:"max_body_bytes"`
}

func (c *Config) Defaults() {
	if c.ListenAddr == "" {
		c.ListenAddr = ":8443"
	}
	if c.CoreSocketPath == "" {
		c.CoreSocketPath = "/var/lib/vram-governor/core.sock"
	}
	if c.MaxHeldRequests == 0 {
		c.MaxHeldRequests = 4096
	}
	if c.MaxBodyBytes == 0 {
		c.MaxBodyBytes = 8 << 20
	}
}

func LoadConfig(path string) (Config, error) {
	var c Config
	b, err := os.ReadFile(path)
	if err != nil {
		return c, err
	}
	if err = yaml.Unmarshal(b, &c); err != nil {
		return c, err
	}
	c.Defaults()
	if c.MaxHeldRequests < 1 || c.MaxBodyBytes < 1 || c.TLSCertFile == "" || c.TLSKeyFile == "" {
		return c, fmt.Errorf("TLS paths and positive hold limits are required")
	}
	return c, nil
}
