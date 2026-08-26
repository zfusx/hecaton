package postgres

import (
	"fmt"
	"strconv"
	"time"
)

type Backend string

const (
	BackendFile     Backend = "file"
	BackendPostgres Backend = "postgres"
)

// RuntimeSelection is an unwired, dependency-free interpretation of the
// frozen backend environment. File mode leaves Postgres at its zero value and
// does not inspect any PostgreSQL-specific setting.
type RuntimeSelection struct {
	Backend  Backend
	Postgres RuntimeOptions
}

// ParseRuntimeEnvironment validates backend selection and nonsecret
// PostgreSQL settings without reading a credential file, importing a driver,
// or opening a connection. It intentionally cannot enable insecure TLS.
func ParseRuntimeEnvironment(lookup func(string) (string, bool)) (RuntimeSelection, error) {
	if lookup == nil {
		return RuntimeSelection{}, fmt.Errorf("%w: environment lookup is required", ErrInvalidRuntimeOptions)
	}
	backendValue, present := lookup("STORE_BACKEND")
	if !present {
		backendValue = string(BackendFile)
	}
	switch Backend(backendValue) {
	case BackendFile:
		return RuntimeSelection{Backend: BackendFile}, nil
	case BackendPostgres:
		return parsePostgresRuntimeEnvironment(lookup)
	default:
		return RuntimeSelection{}, fmt.Errorf("%w: STORE_BACKEND must be file or postgres", ErrInvalidRuntimeOptions)
	}
}

func parsePostgresRuntimeEnvironment(lookup func(string) (string, bool)) (RuntimeSelection, error) {
	if err := rejectAmbientPostgresConfiguration(lookup); err != nil {
		return RuntimeSelection{}, err
	}
	credentialFile, present := lookup("POSTGRES_DSN_FILE")
	if !present || credentialFile == "" {
		return RuntimeSelection{}, fmt.Errorf("%w: POSTGRES_DSN_FILE is required", ErrInvalidRuntimeOptions)
	}
	maxOpenConns, err := requiredIntEnvironment(lookup, "POSTGRES_MAX_OPEN_CONNS")
	if err != nil {
		return RuntimeSelection{}, err
	}
	options := DefaultRuntimeOptions(credentialFile, maxOpenConns)
	if options.MaxIdleConns, err = optionalIntEnvironment(lookup, "POSTGRES_MAX_IDLE_CONNS", options.MaxIdleConns); err != nil {
		return RuntimeSelection{}, err
	}
	if options.ConnMaxIdleTime, err = optionalDurationEnvironment(lookup, "POSTGRES_CONN_MAX_IDLE_TIME", options.ConnMaxIdleTime); err != nil {
		return RuntimeSelection{}, err
	}
	if options.ConnMaxLifetime, err = optionalDurationEnvironment(lookup, "POSTGRES_CONN_MAX_LIFETIME", options.ConnMaxLifetime); err != nil {
		return RuntimeSelection{}, err
	}
	if options.ConnectTimeout, err = optionalDurationEnvironment(lookup, "POSTGRES_CONNECT_TIMEOUT", options.ConnectTimeout); err != nil {
		return RuntimeSelection{}, err
	}
	if options.ProbeTimeout, err = optionalDurationEnvironment(lookup, "POSTGRES_PROBE_TIMEOUT", options.ProbeTimeout); err != nil {
		return RuntimeSelection{}, err
	}
	if err := options.Validate(); err != nil {
		return RuntimeSelection{}, err
	}
	return RuntimeSelection{Backend: BackendPostgres, Postgres: options}, nil
}

func requiredIntEnvironment(lookup func(string) (string, bool), name string) (int, error) {
	value, present := lookup(name)
	if !present || value == "" {
		return 0, fmt.Errorf("%w: %s is required", ErrInvalidRuntimeOptions, name)
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("%w: %s must be an integer", ErrInvalidRuntimeOptions, name)
	}
	return parsed, nil
}

func optionalIntEnvironment(lookup func(string) (string, bool), name string, fallback int) (int, error) {
	value, present := lookup(name)
	if !present {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("%w: %s must be an integer", ErrInvalidRuntimeOptions, name)
	}
	return parsed, nil
}

func optionalDurationEnvironment(lookup func(string) (string, bool), name string, fallback time.Duration) (time.Duration, error) {
	value, present := lookup(name)
	if !present {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("%w: %s must be a duration", ErrInvalidRuntimeOptions, name)
	}
	return parsed, nil
}
