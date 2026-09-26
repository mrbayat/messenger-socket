package config

import (
	"fmt"
	"time"
)

// Duration decodes YAML values like "30m" / "5s" via yaml.v3.
type Duration struct {
	d time.Duration
}

func (d Duration) Duration() time.Duration { return d.d }

func (d *Duration) UnmarshalYAML(unmarshal func(any) error) error {
	var s string
	if err := unmarshal(&s); err != nil {
		return err
	}
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("duration %q: %w", s, err)
	}
	d.d = parsed
	return nil
}

func (d Duration) MarshalYAML() (any, error) {
	return d.d.String(), nil
}
