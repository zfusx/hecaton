package postgres

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestParseRuntimeEnvironmentDefaultsToFileWithoutReadingPostgresSettings(t *testing.T) {
	calls := make([]string, 0, 1)
	selection, err := ParseRuntimeEnvironment(func(name string) (string, bool) {
		calls = append(calls, name)
		if name != "STORE_BACKEND" {
			t.Fatalf("file mode inspected PostgreSQL setting %s", name)
		}
		return "", false
	})
	if err != nil {
		t.Fatalf("ParseRuntimeEnvironment: %v", err)
	}
	if selection.Backend != BackendFile || selection.Postgres != (RuntimeOptions{}) {
		t.Fatalf("selection = %+v, want file with zero PostgreSQL options", selection)
	}
	if len(calls) != 1 || calls[0] != "STORE_BACKEND" {
		t.Fatalf("environment calls = %v, want STORE_BACKEND only", calls)
	}
}

func TestParseRuntimeEnvironmentAcceptsExplicitFileWithoutReadingPostgresSettings(t *testing.T) {
	selection, err := ParseRuntimeEnvironment(func(name string) (string, bool) {
		if name != "STORE_BACKEND" {
			t.Fatalf("file mode inspected PostgreSQL setting %s", name)
		}
		return "file", true
	})
	if err != nil || selection.Backend != BackendFile {
		t.Fatalf("selection = %+v, error = %v", selection, err)
	}
}

func TestParseRuntimeEnvironmentPostgresDefaults(t *testing.T) {
	values := map[string]string{
		"STORE_BACKEND":           "postgres",
		"POSTGRES_DSN_FILE":       "/run/credentials/hecaton-postgres-dsn",
		"POSTGRES_MAX_OPEN_CONNS": "12",
	}
	selection, err := ParseRuntimeEnvironment(mapEnvironment(values))
	if err != nil {
		t.Fatalf("ParseRuntimeEnvironment: %v", err)
	}
	if selection.Backend != BackendPostgres {
		t.Fatalf("backend = %q, want postgres", selection.Backend)
	}
	options := selection.Postgres
	if options.CredentialFile != values["POSTGRES_DSN_FILE"] || options.MaxOpenConns != 12 || options.MaxIdleConns != 4 ||
		options.ConnMaxIdleTime != 5*time.Minute || options.ConnMaxLifetime != 30*time.Minute ||
		options.ConnectTimeout != 5*time.Second || options.ProbeTimeout != 5*time.Second || options.AllowInsecureLoopback {
		t.Fatalf("unexpected PostgreSQL defaults: %+v", options)
	}
}

func TestParseRuntimeEnvironmentPostgresOverrides(t *testing.T) {
	values := map[string]string{
		"STORE_BACKEND":               "postgres",
		"POSTGRES_DSN_FILE":           "/run/credentials/hecaton-postgres-dsn",
		"POSTGRES_MAX_OPEN_CONNS":     "20",
		"POSTGRES_MAX_IDLE_CONNS":     "7",
		"POSTGRES_CONN_MAX_IDLE_TIME": "45s",
		"POSTGRES_CONN_MAX_LIFETIME":  "10m",
		"POSTGRES_CONNECT_TIMEOUT":    "3s",
		"POSTGRES_PROBE_TIMEOUT":      "7s",
	}
	selection, err := ParseRuntimeEnvironment(mapEnvironment(values))
	if err != nil {
		t.Fatalf("ParseRuntimeEnvironment: %v", err)
	}
	options := selection.Postgres
	if options.MaxOpenConns != 20 || options.MaxIdleConns != 7 || options.ConnMaxIdleTime != 45*time.Second ||
		options.ConnMaxLifetime != 10*time.Minute || options.ConnectTimeout != 3*time.Second || options.ProbeTimeout != 7*time.Second {
		t.Fatalf("unexpected PostgreSQL overrides: %+v", options)
	}
}

func TestParseRuntimeEnvironmentRejectsInvalidOrIncompleteSettingsWithoutLeakingValues(t *testing.T) {
	base := map[string]string{
		"STORE_BACKEND":           "postgres",
		"POSTGRES_DSN_FILE":       "/run/credentials/hecaton-postgres-dsn",
		"POSTGRES_MAX_OPEN_CONNS": "8",
	}
	tests := map[string]map[string]string{
		"invalid backend": {
			"STORE_BACKEND": "fake-secret-backend",
		},
		"missing credential": {
			"STORE_BACKEND":           "postgres",
			"POSTGRES_MAX_OPEN_CONNS": "8",
		},
		"relative credential": withEnvironment(base, "POSTGRES_DSN_FILE", "fake-secret-relative"),
		"missing max open": {
			"STORE_BACKEND":     "postgres",
			"POSTGRES_DSN_FILE": "/run/credentials/hecaton-postgres-dsn",
		},
		"invalid max open":     withEnvironment(base, "POSTGRES_MAX_OPEN_CONNS", "fake-secret-integer"),
		"zero max open":        withEnvironment(base, "POSTGRES_MAX_OPEN_CONNS", "0"),
		"excess max idle":      withEnvironment(base, "POSTGRES_MAX_IDLE_CONNS", "9"),
		"invalid max idle":     withEnvironment(base, "POSTGRES_MAX_IDLE_CONNS", "fake-secret-idle"),
		"invalid idle time":    withEnvironment(base, "POSTGRES_CONN_MAX_IDLE_TIME", "fake-secret-duration"),
		"zero lifetime":        withEnvironment(base, "POSTGRES_CONN_MAX_LIFETIME", "0s"),
		"invalid connect time": withEnvironment(base, "POSTGRES_CONNECT_TIMEOUT", "fake-secret-connect"),
		"zero probe time":      withEnvironment(base, "POSTGRES_PROBE_TIMEOUT", "0s"),
	}
	for name, values := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := ParseRuntimeEnvironment(mapEnvironment(values))
			if !errors.Is(err, ErrInvalidRuntimeOptions) {
				t.Fatalf("ParseRuntimeEnvironment error = %v, want ErrInvalidRuntimeOptions", err)
			}
			if strings.Contains(err.Error(), "fake-secret") {
				t.Fatalf("error leaked setting value: %v", err)
			}
		})
	}
}

func TestParseRuntimeEnvironmentRejectsAmbientPostgresConfiguration(t *testing.T) {
	for _, name := range []string{"POSTGRES_DSN", "PGHOST", "PGPASSWORD", "PGSERVICEFILE", "PGREQUIREAUTH"} {
		t.Run(name, func(t *testing.T) {
			values := map[string]string{
				"STORE_BACKEND":           "postgres",
				"POSTGRES_DSN_FILE":       "/run/credentials/hecaton-postgres-dsn",
				"POSTGRES_MAX_OPEN_CONNS": "8",
				name:                      "fake-secret-ambient",
			}
			_, err := ParseRuntimeEnvironment(mapEnvironment(values))
			if !errors.Is(err, ErrInvalidCredential) {
				t.Fatalf("ParseRuntimeEnvironment error = %v, want ErrInvalidCredential", err)
			}
			if strings.Contains(err.Error(), values[name]) {
				t.Fatalf("error leaked ambient value: %v", err)
			}
		})
	}
}

func TestParseRuntimeEnvironmentRejectsNilLookup(t *testing.T) {
	if _, err := ParseRuntimeEnvironment(nil); !errors.Is(err, ErrInvalidRuntimeOptions) {
		t.Fatalf("ParseRuntimeEnvironment error = %v, want ErrInvalidRuntimeOptions", err)
	}
}

func mapEnvironment(values map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		value, present := values[name]
		return value, present
	}
}

func withEnvironment(base map[string]string, name, value string) map[string]string {
	copy := make(map[string]string, len(base)+1)
	for key, current := range base {
		copy[key] = current
	}
	copy[name] = value
	return copy
}
