package pulse

import "fmt"

// ConfigError indicates an invalid engine or HTTP handler configuration.
type ConfigError struct {
	Field   string
	Message string
}

func (e *ConfigError) Error() string {
	return fmt.Sprintf("pulse: invalid %s: %s", e.Field, e.Message)
}
