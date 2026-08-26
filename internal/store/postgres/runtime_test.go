package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

func TestRuntimeConnectionConfigAppliesOwnedSettings(t *testing.T) {
	options := DefaultRuntimeOptions("/run/credentials/postgres-dsn", 9)
	options.ConnectTimeout = 2300 * time.Millisecond
	credential := Credential{uri: "postgresql://worker:fake-password@127.0.0.1:5432/hecaton?sslmode=disable&application_name=ignored"}
	config, err := runtimeConnectionConfig(options, credential)
	if err != nil {
		t.Fatalf("runtimeConnectionConfig: %v", err)
	}
	if config.ConnectTimeout != options.ConnectTimeout {
		t.Fatalf("connect timeout = %s, want %s", config.ConnectTimeout, options.ConnectTimeout)
	}
	if config.RuntimeParams["application_name"] != "hecaton" {
		t.Fatalf("application_name = %q, want hecaton", config.RuntimeParams["application_name"])
	}
	if config.Password != "fake-password" || config.Database != "hecaton" || config.User != "worker" {
		t.Fatal("driver configuration did not retain parsed fake credential fields")
	}
}

func TestRuntimeConnectionConfigRedactsParserFailure(t *testing.T) {
	secret := "fake-secret-mode"
	credential := Credential{uri: "postgresql://worker:fake-password@127.0.0.1/hecaton?sslmode=disable&default_query_exec_mode=" + secret}
	_, err := runtimeConnectionConfig(DefaultRuntimeOptions("/run/credentials/postgres-dsn", 4), credential)
	if !errors.Is(err, ErrRuntimeInitialization) {
		t.Fatalf("runtimeConnectionConfig error = %v, want ErrRuntimeInitialization", err)
	}
	if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "fake-password") {
		t.Fatalf("parser error leaked connection material: %v", err)
	}
}

func TestOpenRuntimeRejectsCanceledContextWithoutConnecting(t *testing.T) {
	clearAmbientPostgresVariables(t)
	path := writeCredential(t, "postgresql://worker:fake-password@127.0.0.1:1/hecaton?sslmode=disable", 0o400)
	options := DefaultRuntimeOptions(path, 2)
	options.AllowInsecureLoopback = true
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	runtime, err := OpenRuntime(ctx, options)
	if runtime != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("OpenRuntime = (%v, %v), want nil context.Canceled", runtime, err)
	}
}

func TestOpenRuntimeUnavailableErrorDoesNotLeakCredential(t *testing.T) {
	clearAmbientPostgresVariables(t)
	password := "fake-secret-unavailable"
	path := writeCredential(t, fmt.Sprintf("postgresql://worker:%s@127.0.0.1:1/hecaton?sslmode=disable", password), 0o400)
	options := DefaultRuntimeOptions(path, 2)
	options.ConnectTimeout = 100 * time.Millisecond
	options.ProbeTimeout = 500 * time.Millisecond
	options.AllowInsecureLoopback = true
	runtime, err := OpenRuntime(context.Background(), options)
	if runtime != nil || err == nil {
		t.Fatalf("OpenRuntime = (%v, %v), want unavailable error", runtime, err)
	}
	if strings.Contains(err.Error(), password) {
		t.Fatalf("runtime error leaked password: %v", err)
	}
}

func TestRuntimeCloseIsNilSafe(t *testing.T) {
	var runtime *Runtime
	if err := runtime.Close(); err != nil {
		t.Fatalf("nil Runtime.Close: %v", err)
	}
	if got := runtime.Store(); got != nil {
		t.Fatalf("nil Runtime.Store = %v, want nil", got)
	}
	zero := &Runtime{}
	if err := zero.Close(); err != nil {
		t.Fatalf("zero Runtime.Close: %v", err)
	}
}

func TestOpenRuntimeRejectsInvalidCredentialBeforeDriver(t *testing.T) {
	clearAmbientPostgresVariables(t)
	path := writeCredential(t, "not-a-postgres-uri", os.FileMode(0o400))
	runtime, err := OpenRuntime(context.Background(), DefaultRuntimeOptions(path, 2))
	if runtime != nil || !errors.Is(err, ErrInvalidCredential) {
		t.Fatalf("OpenRuntime = (%v, %v), want ErrInvalidCredential", runtime, err)
	}
}
