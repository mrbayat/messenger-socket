package config

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/matfagroup/confkit"
	"gopkg.in/yaml.v3"
)

// Load reads config.{APP_ENV}.yaml from ./config and fills Secrets via loader.
func Load(ctx context.Context, loader *confkit.Loader) (*Config, error) {
	env := loader.Env()
	path, err := findYAML(env)
	if err != nil {
		return nil, err
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		abs = path
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", abs, err)
	}

	var cfg Config
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return nil, fmt.Errorf("config: parse %s: %w", abs, err)
	}
	cfg.YAMLPath = abs

	if err := loader.Into(ctx, &cfg.Secrets); err != nil {
		return nil, fmt.Errorf("config: vault: %w", err)
	}
	if err := cfg.Validate(loader.Service(), env); err != nil {
		return nil, fmt.Errorf("config: validate:\n%w", err)
	}
	return &cfg, nil
}

func findYAML(env string) (string, error) {
	name := "config." + env + ".yaml"
	candidate := filepath.Join("config", name)
	if _, err := os.Stat(candidate); err == nil {
		return candidate, nil
	}
	abs, _ := filepath.Abs(candidate)
	return "", fmt.Errorf("config: %s not found (looked at %s)", name, abs)
}
