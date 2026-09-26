package main

import (
	"context"
	"fmt"
	"time"

	"github.com/matfagroup/confkit"

	appconfig "socket-gateway-service/internal/config"
	infracfg "socket-gateway-service/internal/infrastructure/config"
)

func loadProcessConfig() (*appconfig.Config, *infracfg.Config, error) {
	bootCtx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	opts, err := confkit.OptionsFromEnv()
	if err != nil {
		return nil, nil, err
	}
	loader, err := confkit.New(bootCtx, opts)
	if err != nil {
		return nil, nil, err
	}

	cfg, loadErr := appconfig.Load(bootCtx, loader)
	if err := loader.RevokeSelf(bootCtx); err != nil {
		if loadErr != nil {
			return nil, nil, fmt.Errorf("load: %w; revoke: %v", loadErr, err)
		}
		return nil, nil, fmt.Errorf("revoke: %w", err)
	}
	if loadErr != nil {
		return nil, nil, loadErr
	}
	_ = loader.Close()

	appconfig.ClearOTLPProcessEnv()

	runtime, err := cfg.ToInfra()
	if err != nil {
		return nil, nil, err
	}
	return cfg, runtime, nil
}
