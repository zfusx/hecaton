package postgres

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"
)

const maxPostgresCredentialBytes = 16 * 1024

var (
	ErrInvalidRuntimeOptions = errors.New("invalid PostgreSQL runtime options")
	ErrInvalidCredential     = errors.New("invalid PostgreSQL credential")
)

var ambientPostgresVariables = []string{
	"POSTGRES_DSN",
	"PGHOST",
	"PGPORT",
	"PGDATABASE",
	"PGUSER",
	"PGPASSWORD",
	"PGPASSFILE",
	"PGAPPNAME",
	"PGCONNECT_TIMEOUT",
	"PGSSLMODE",
	"PGSSLKEY",
	"PGSSLCERT",
	"PGSSNI",
	"PGSSLROOTCERT",
	"PGSSLPASSWORD",
	"PGSSLNEGOTIATION",
	"PGTARGETSESSIONATTRS",
	"PGSERVICE",
	"PGSERVICEFILE",
	"PGTZ",
	"PGOPTIONS",
	"PGMINPROTOCOLVERSION",
	"PGMAXPROTOCOLVERSION",
	"PGCHANNELBINDING",
	"PGREQUIREAUTH",
}

// RuntimeOptions is the dependency-free configuration boundary for a future
// PostgreSQL driver adapter. It does not open a connection or apply schema.
type RuntimeOptions struct {
	CredentialFile        string
	MaxOpenConns          int
	MaxIdleConns          int
	ConnMaxIdleTime       time.Duration
	ConnMaxLifetime       time.Duration
	ConnectTimeout        time.Duration
	ProbeTimeout          time.Duration
	AllowInsecureLoopback bool
}

// DefaultRuntimeOptions applies the frozen runtime defaults. The caller must
// still provide an absolute credential path and a positive connection budget.
func DefaultRuntimeOptions(credentialFile string, maxOpenConns int) RuntimeOptions {
	maxIdleConns := maxOpenConns
	if maxIdleConns > 4 {
		maxIdleConns = 4
	}
	if maxIdleConns < 0 {
		maxIdleConns = 0
	}
	return RuntimeOptions{
		CredentialFile:  credentialFile,
		MaxOpenConns:    maxOpenConns,
		MaxIdleConns:    maxIdleConns,
		ConnMaxIdleTime: 5 * time.Minute,
		ConnMaxLifetime: 30 * time.Minute,
		ConnectTimeout:  5 * time.Second,
		ProbeTimeout:    5 * time.Second,
	}
}

func (options RuntimeOptions) Validate() error {
	if options.CredentialFile == "" || !filepath.IsAbs(options.CredentialFile) {
		return fmt.Errorf("%w: credential file must be an absolute path", ErrInvalidRuntimeOptions)
	}
	if options.MaxOpenConns < 1 || options.MaxOpenConns > 1024 {
		return fmt.Errorf("%w: max open connections must be between 1 and 1024", ErrInvalidRuntimeOptions)
	}
	if options.MaxIdleConns < 0 || options.MaxIdleConns > options.MaxOpenConns {
		return fmt.Errorf("%w: max idle connections must be between zero and max open connections", ErrInvalidRuntimeOptions)
	}
	if options.ConnMaxIdleTime <= 0 {
		return fmt.Errorf("%w: max idle time must be positive", ErrInvalidRuntimeOptions)
	}
	if options.ConnMaxLifetime <= 0 {
		return fmt.Errorf("%w: max lifetime must be positive", ErrInvalidRuntimeOptions)
	}
	if options.ConnectTimeout <= 0 {
		return fmt.Errorf("%w: connect timeout must be positive", ErrInvalidRuntimeOptions)
	}
	if options.ProbeTimeout <= 0 {
		return fmt.Errorf("%w: probe timeout must be positive", ErrInvalidRuntimeOptions)
	}
	return nil
}

// Credential deliberately withholds its connection string from exported
// accessors and formatting. A future driver adapter in this package may unwrap
// it without making accidental logs useful to an attacker.
type Credential struct {
	uri string
}

func (Credential) String() string   { return "[REDACTED]" }
func (Credential) GoString() string { return "[REDACTED]" }

func (credential Credential) connectionString() string {
	return credential.uri
}

// LoadCredential validates the complete fail-closed credential boundary but
// does not import a driver, open a connection, or mutate a database.
func LoadCredential(options RuntimeOptions) (Credential, error) {
	if err := options.Validate(); err != nil {
		return Credential{}, err
	}
	if err := rejectAmbientPostgresConfiguration(os.LookupEnv); err != nil {
		return Credential{}, err
	}

	beforeOpen, err := os.Lstat(options.CredentialFile)
	if err != nil {
		return Credential{}, fmt.Errorf("%w: inspect credential file: %v", ErrInvalidCredential, err)
	}
	if beforeOpen.Mode()&os.ModeSymlink != 0 || !beforeOpen.Mode().IsRegular() {
		return Credential{}, fmt.Errorf("%w: credential path must name a regular file directly", ErrInvalidCredential)
	}
	if beforeOpen.Mode().Perm()&0o400 == 0 || beforeOpen.Mode().Perm()&0o077 != 0 {
		return Credential{}, fmt.Errorf("%w: credential file permissions must be owner-readable with no group or world bits", ErrInvalidCredential)
	}

	file, err := os.Open(options.CredentialFile)
	if err != nil {
		return Credential{}, fmt.Errorf("%w: open credential file: %v", ErrInvalidCredential, err)
	}
	defer func() { _ = file.Close() }()
	afterOpen, err := file.Stat()
	if err != nil {
		return Credential{}, fmt.Errorf("%w: inspect opened credential file: %v", ErrInvalidCredential, err)
	}
	if !afterOpen.Mode().IsRegular() || !os.SameFile(beforeOpen, afterOpen) {
		return Credential{}, fmt.Errorf("%w: credential file changed while opening", ErrInvalidCredential)
	}

	raw, err := io.ReadAll(io.LimitReader(file, maxPostgresCredentialBytes+1))
	if err != nil {
		return Credential{}, fmt.Errorf("%w: read credential file: %v", ErrInvalidCredential, err)
	}
	defer clear(raw)
	if len(raw) > maxPostgresCredentialBytes {
		return Credential{}, fmt.Errorf("%w: credential exceeds %d bytes", ErrInvalidCredential, maxPostgresCredentialBytes)
	}
	if strings.HasSuffix(string(raw), "\r\n") {
		raw = raw[:len(raw)-2]
	} else if len(raw) > 0 && raw[len(raw)-1] == '\n' {
		raw = raw[:len(raw)-1]
	}
	if len(raw) == 0 || !utf8.Valid(raw) || strings.IndexByte(string(raw), 0) >= 0 {
		return Credential{}, fmt.Errorf("%w: credential must be nonempty UTF-8 without NUL bytes", ErrInvalidCredential)
	}

	connectionString := string(raw)
	if err := validateCredentialURI(connectionString, options.AllowInsecureLoopback); err != nil {
		return Credential{}, err
	}
	return Credential{uri: connectionString}, nil
}

func rejectAmbientPostgresConfiguration(lookup func(string) (string, bool)) error {
	for _, name := range ambientPostgresVariables {
		if value, _ := lookup(name); value != "" {
			return fmt.Errorf("%w: ambient variable %s is not allowed", ErrInvalidCredential, name)
		}
	}
	return nil
}

func validateCredentialURI(connectionString string, allowInsecureLoopback bool) error {
	parsed, err := url.Parse(connectionString)
	if err != nil {
		return fmt.Errorf("%w: URI parsing failed", ErrInvalidCredential)
	}
	if parsed.Scheme != "postgres" && parsed.Scheme != "postgresql" {
		return fmt.Errorf("%w: URI scheme must be postgres or postgresql", ErrInvalidCredential)
	}
	if parsed.Opaque != "" || parsed.Fragment != "" {
		return fmt.Errorf("%w: opaque URIs and fragments are not allowed", ErrInvalidCredential)
	}
	if parsed.User == nil || parsed.User.Username() == "" {
		return fmt.Errorf("%w: URI must contain an explicit user", ErrInvalidCredential)
	}
	if password, present := parsed.User.Password(); !present || password == "" {
		return fmt.Errorf("%w: URI must contain an explicit nonempty password", ErrInvalidCredential)
	}
	if parsed.Hostname() == "" || strings.Contains(parsed.Host, ",") {
		return fmt.Errorf("%w: URI must contain exactly one host", ErrInvalidCredential)
	}
	if parsed.Path == "" || parsed.Path == "/" {
		return fmt.Errorf("%w: URI must contain an explicit database", ErrInvalidCredential)
	}

	query, err := url.ParseQuery(parsed.RawQuery)
	if err != nil {
		return fmt.Errorf("%w: URI query parsing failed", ErrInvalidCredential)
	}
	for name := range query {
		switch strings.ToLower(name) {
		case "host", "port", "user", "password", "dbname", "database", "passfile", "service", "servicefile", "connect_timeout":
			return fmt.Errorf("%w: URI query option %s is not allowed", ErrInvalidCredential, strings.ToLower(name))
		}
	}
	sslModes, present := query["sslmode"]
	if !present || len(sslModes) != 1 {
		return fmt.Errorf("%w: URI must contain exactly one sslmode", ErrInvalidCredential)
	}
	if sslModes[0] == "verify-full" {
		return nil
	}
	if sslModes[0] == "disable" && allowInsecureLoopback && isLoopbackHost(parsed.Hostname()) {
		return nil
	}
	return fmt.Errorf("%w: sslmode must be verify-full except for an explicitly allowed disposable loopback proof", ErrInvalidCredential)
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	address := net.ParseIP(host)
	return address != nil && address.IsLoopback()
}
