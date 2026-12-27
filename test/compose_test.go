package test

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

// Check the shipped Compose examples, independently of the docker run options in test/docker.
func TestComposeDefaults(t *testing.T) {
	files, err := filepath.Glob("../deploy/docker/*.yml")
	if err != nil || len(files) == 0 {
		t.Fatalf("Compose files: %v, %v", files, err)
	}
	for _, file := range files {
		t.Run(filepath.Base(file), func(t *testing.T) {
			var config struct {
				Services map[string]struct {
					ReadOnly bool     `yaml:"read_only"`
					CapDrop  []string `yaml:"cap_drop"`
					Security []string `yaml:"security_opt"`
					Ports    []string
					Volumes  []yaml.Node
				}
			}
			if err := yaml.Unmarshal(readFile(t, file), &config); err != nil {
				t.Fatal(err)
			}
			if len(config.Services) == 0 {
				t.Fatal("no services")
			}
			for name, service := range config.Services {
				if !service.ReadOnly {
					t.Errorf("%s: expected a read-only root filesystem", name)
				}
				if !slices.Contains(service.CapDrop, "ALL") || !slices.Contains(service.Security, "no-new-privileges:true") {
					t.Errorf("%s: cap_drop = %v, security_opt = %v", name, service.CapDrop, service.Security)
				}
				for _, port := range service.Ports {
					if !strings.HasPrefix(port, "127.0.0.1:") {
						t.Errorf("%s: expected a loopback port, got %q", name, port)
					}
				}
				if !slices.ContainsFunc(service.Volumes, func(v yaml.Node) bool {
					return strings.HasSuffix(v.Value, ":/etc/"+name+":ro")
				}) {
					t.Errorf("%s: expected a read-only configuration directory", name)
				}
			}
		})
	}
}
