package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	queue "github.com/zfusx/hecaton/internal/store"
)

var ErrRuntimeInitialization = errors.New("PostgreSQL runtime initialization failed")

// Runtime owns the future opt-in PostgreSQL Store and its database/sql pool.
// OpenRuntime is the only constructor and performs readiness before returning.
type Runtime struct {
	db        *sql.DB
	store     *Store
	closeOnce sync.Once
	closeErr  error
}

// OpenRuntime loads the projected credential, constructs a bounded pgx stdlib
// pool, and proves schema readiness before returning. It never migrates or
// falls back to FileStore, and all pgx errors are replaced by stable classes.
func OpenRuntime(ctx context.Context, options RuntimeOptions) (*Runtime, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: context is required", ErrRuntimeInitialization)
	}
	credential, err := LoadCredential(options)
	if err != nil {
		return nil, err
	}
	config, err := runtimeConnectionConfig(options, credential)
	if err != nil {
		return nil, err
	}
	db := stdlib.OpenDB(*config)
	db.SetMaxOpenConns(options.MaxOpenConns)
	db.SetMaxIdleConns(options.MaxIdleConns)
	db.SetConnMaxIdleTime(options.ConnMaxIdleTime)
	db.SetConnMaxLifetime(options.ConnMaxLifetime)

	store, err := NewStore(db)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("%w: construct store", ErrRuntimeInitialization)
	}
	probeCtx, cancel := context.WithTimeout(ctx, options.ProbeTimeout)
	defer cancel()
	if err := store.Probe(probeCtx); err != nil {
		_ = db.Close()
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
			errors.Is(err, queue.ErrBackendUnavailable) || errors.Is(err, queue.ErrSchemaIncompatible) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: readiness probe", ErrRuntimeInitialization)
	}
	return &Runtime{db: db, store: store}, nil
}

func runtimeConnectionConfig(options RuntimeOptions, credential Credential) (*pgx.ConnConfig, error) {
	config, err := pgx.ParseConfig(credential.connectionString())
	if err != nil {
		return nil, fmt.Errorf("%w: parse driver configuration", ErrRuntimeInitialization)
	}
	dialer := &net.Dialer{Timeout: options.ConnectTimeout}
	config.ConnectTimeout = options.ConnectTimeout
	config.DialFunc = dialer.DialContext
	if config.RuntimeParams == nil {
		config.RuntimeParams = make(map[string]string)
	}
	config.RuntimeParams["application_name"] = "hecaton"
	return config, nil
}

func (runtime *Runtime) Store() *Store {
	if runtime == nil {
		return nil
	}
	return runtime.store
}

// Close is idempotent. Callers stop admission and Manager before closing the
// runtime so no worker retains a database lease transaction boundary.
func (runtime *Runtime) Close() error {
	if runtime == nil || runtime.db == nil {
		return nil
	}
	runtime.closeOnce.Do(func() {
		runtime.closeErr = runtime.db.Close()
	})
	return runtime.closeErr
}
