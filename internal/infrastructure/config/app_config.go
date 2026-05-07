package config

// AppConfig groups settings that describe the application itself rather than
// any external dependency.
type AppConfig struct {
	Name string `mapstructure:"APP_NAME"`
	Env  string `mapstructure:"APP_ENV"`
	Port int    `mapstructure:"APP_PORT"`
}

// Validate ensures all required AppConfig fields are present and well-formed.
func (c AppConfig) Validate() error {
	if c.Name == "" {
		return missingField("APP_NAME")
	}
	if c.Env == "" {
		return missingField("APP_ENV")
	}
	if c.Port <= 0 || c.Port > 65535 {
		return invalidValue("APP_PORT", "must be in range 1..65535")
	}
	return nil
}
