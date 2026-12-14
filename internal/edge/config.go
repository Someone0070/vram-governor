package edge

import (
	"fmt"
	"net"
	"os"
	"strconv"

	"gopkg.in/yaml.v3"
)

type Config struct {
	ListenAddr       string   `yaml:"listen_addr"`
	HTTPListenAddr   string   `yaml:"http_listen_addr"`
	HTTPAllowedCIDRs []string `yaml:"http_allowed_cidrs"`
	HTTPAllowedHosts []string `yaml:"http_allowed_hosts"`
	TLSCertFile      string   `yaml:"tls_cert_file"`
	TLSKeyFile       string   `yaml:"tls_key_file"`
	CoreSocketPath   string   `yaml:"core_socket_path"`
	MaxHeldRequests  int      `yaml:"max_held_requests"`
	MaxBodyBytes     int64    `yaml:"max_body_bytes"`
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
	if c.HTTPListenAddr != "" {
		host, httpPort, err := net.SplitHostPort(c.HTTPListenAddr)
		if err != nil || host == "" || net.ParseIP(host) == nil || net.ParseIP(host).IsUnspecified() {
			return c, fmt.Errorf("http_listen_addr must use an explicit, specific IP address (not a wildcard)")
		}
		_, tlsPort, err := net.SplitHostPort(c.ListenAddr)
		if err != nil {
			return c, fmt.Errorf("listen_addr must be a valid host:port address: %w", err)
		}
		httpPortNumber, httpPortErr := numericPort(httpPort)
		if httpPortErr != nil {
			return c, fmt.Errorf("http_listen_addr must use a numeric port from 1 to 65535")
		}
		tlsPortNumber, tlsPortErr := numericPort(tlsPort)
		if tlsPortErr != nil {
			return c, fmt.Errorf("listen_addr must use a numeric port from 1 to 65535 when http_listen_addr is enabled")
		}
		if httpPortNumber == tlsPortNumber {
			return c, fmt.Errorf("http_listen_addr and listen_addr must use different ports")
		}
		if len(c.HTTPAllowedCIDRs) == 0 {
			return c, fmt.Errorf("http_allowed_cidrs is required when http_listen_addr is enabled")
		}
		for _, raw := range c.HTTPAllowedCIDRs {
			_, block, err := net.ParseCIDR(raw)
			if err != nil {
				return c, fmt.Errorf("invalid http_allowed_cidrs entry %q: %w", raw, err)
			}
			if !privateCIDR(block) {
				return c, fmt.Errorf("http_allowed_cidrs entry %q must be a private or loopback network", raw)
			}
		}
		for _, host := range c.HTTPAllowedHosts {
			if host == "" || net.ParseIP(host) != nil || host == "*" {
				return c, fmt.Errorf("http_allowed_hosts entries must be explicit DNS names")
			}
		}
	}
	return c, nil
}

func numericPort(raw string) (int, error) {
	if raw == "" {
		return 0, fmt.Errorf("port is empty")
	}
	for _, char := range raw {
		if char < '0' || char > '9' {
			return 0, fmt.Errorf("port %q is not numeric", raw)
		}
	}
	port, err := strconv.Atoi(raw)
	if err != nil || port < 1 || port > 65535 {
		return 0, fmt.Errorf("invalid port %q", raw)
	}
	return port, nil
}

func privateCIDR(block *net.IPNet) bool {
	privateBlocks := []string{"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "127.0.0.0/8", "fc00::/7", "::1/128"}
	for _, raw := range privateBlocks {
		_, allowed, _ := net.ParseCIDR(raw)
		if len(block.Mask) != len(allowed.Mask) {
			continue
		}
		blockOnes, blockBits := block.Mask.Size()
		allowedOnes, _ := allowed.Mask.Size()
		if blockBits == 0 || blockOnes < allowedOnes || !allowed.Contains(block.IP) {
			continue
		}
		last := append(net.IP(nil), block.IP...)
		for i := range last {
			last[i] |= ^block.Mask[i]
		}
		if allowed.Contains(last) {
			return true
		}
	}
	return false
}
