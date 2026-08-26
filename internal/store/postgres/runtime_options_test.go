package postgres

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const testCredential = "postgresql://worker:fake-password@db.example.test/hecaton?sslmode=verify-full"

func TestDefaultRuntimeOptions(t *testing.T) {
	options := DefaultRuntimeOptions("/run/credentials/postgres-dsn", 12)
	if options.MaxIdleConns != 4 || options.ConnMaxIdleTime != 5*time.Minute ||
		options.ConnMaxLifetime != 30*time.Minute || options.ConnectTimeout != 5*time.Second ||
		options.ProbeTimeout != 5*time.Second {
		t.Fatalf("unexpected defaults: %+v", options)
	}
	if err := options.Validate(); err != nil {
		t.Fatalf("validate defaults: %v", err)
	}

	small := DefaultRuntimeOptions("/run/credentials/postgres-dsn", 2)
	if small.MaxIdleConns != 2 {
		t.Fatalf("small pool idle default = %d, want 2", small.MaxIdleConns)
	}
}

func TestRuntimeOptionsRejectInvalidValues(t *testing.T) {
	valid := DefaultRuntimeOptions("/run/credentials/postgres-dsn", 8)
	tests := map[string]func(*RuntimeOptions){
		"relative credential":  func(options *RuntimeOptions) { options.CredentialFile = "secret" },
		"zero max open":        func(options *RuntimeOptions) { options.MaxOpenConns = 0 },
		"excess max open":      func(options *RuntimeOptions) { options.MaxOpenConns = 1025 },
		"negative max idle":    func(options *RuntimeOptions) { options.MaxIdleConns = -1 },
		"excess max idle":      func(options *RuntimeOptions) { options.MaxIdleConns = 9 },
		"zero max idle time":   func(options *RuntimeOptions) { options.ConnMaxIdleTime = 0 },
		"zero max lifetime":    func(options *RuntimeOptions) { options.ConnMaxLifetime = 0 },
		"zero connect timeout": func(options *RuntimeOptions) { options.ConnectTimeout = 0 },
		"zero probe timeout":   func(options *RuntimeOptions) { options.ProbeTimeout = 0 },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			options := valid
			mutate(&options)
			if err := options.Validate(); !errors.Is(err, ErrInvalidRuntimeOptions) {
				t.Fatalf("Validate() error = %v, want ErrInvalidRuntimeOptions", err)
			}
		})
	}
}

func TestLoadCredentialAcceptsSecureFileAndRedactsFormatting(t *testing.T) {
	clearAmbientPostgresVariables(t)
	for _, suffix := range []string{"", "\n", "\r\n"} {
		t.Run(fmt.Sprintf("suffix-%q", suffix), func(t *testing.T) {
			path := writeCredential(t, testCredential+suffix, 0o400)
			credential, err := LoadCredential(DefaultRuntimeOptions(path, 4))
			if err != nil {
				t.Fatalf("LoadCredential: %v", err)
			}
			if got := credential.connectionString(); got != testCredential {
				t.Fatalf("connection string = %q, want exact credential", got)
			}
			for _, formatted := range []string{fmt.Sprint(credential), fmt.Sprintf("%+v", credential), fmt.Sprintf("%#v", credential)} {
				if formatted != "[REDACTED]" {
					t.Fatalf("formatted credential = %q, want redaction", formatted)
				}
			}
		})
	}
}

func TestLoadCredentialRejectsUnsafeFiles(t *testing.T) {
	clearAmbientPostgresVariables(t)
	t.Run("group readable", func(t *testing.T) {
		path := writeCredential(t, testCredential, 0o640)
		if _, err := LoadCredential(DefaultRuntimeOptions(path, 4)); !errors.Is(err, ErrInvalidCredential) {
			t.Fatalf("LoadCredential error = %v, want ErrInvalidCredential", err)
		}
	})
	t.Run("directory", func(t *testing.T) {
		if _, err := LoadCredential(DefaultRuntimeOptions(t.TempDir(), 4)); !errors.Is(err, ErrInvalidCredential) {
			t.Fatalf("LoadCredential error = %v, want ErrInvalidCredential", err)
		}
	})
	t.Run("symlink", func(t *testing.T) {
		target := writeCredential(t, testCredential, 0o400)
		link := filepath.Join(t.TempDir(), "credential-link")
		if err := os.Symlink(target, link); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		if _, err := LoadCredential(DefaultRuntimeOptions(link, 4)); !errors.Is(err, ErrInvalidCredential) {
			t.Fatalf("LoadCredential error = %v, want ErrInvalidCredential", err)
		}
	})
	t.Run("oversized", func(t *testing.T) {
		path := writeCredential(t, strings.Repeat("x", maxPostgresCredentialBytes+1), 0o400)
		if _, err := LoadCredential(DefaultRuntimeOptions(path, 4)); !errors.Is(err, ErrInvalidCredential) {
			t.Fatalf("LoadCredential error = %v, want ErrInvalidCredential", err)
		}
	})
}

func TestLoadCredentialRejectsUnsafeContentWithoutLeakingIt(t *testing.T) {
	clearAmbientPostgresVariables(t)
	tests := map[string]string{
		"empty":         "",
		"double LF":     testCredential + "\n\n",
		"bare CR":       testCredential + "\r",
		"NUL":           testCredential + "\x00",
		"invalid UTF-8": string([]byte{0xff, 0xfe}),
		"parse secret":  "not-a-uri-with-fake-secret",
	}
	for name, content := range tests {
		t.Run(name, func(t *testing.T) {
			path := writeCredential(t, content, 0o400)
			_, err := LoadCredential(DefaultRuntimeOptions(path, 4))
			if !errors.Is(err, ErrInvalidCredential) {
				t.Fatalf("LoadCredential error = %v, want ErrInvalidCredential", err)
			}
			if strings.Contains(err.Error(), content) && content != "" {
				t.Fatalf("error leaked credential content: %v", err)
			}
		})
	}
}

func TestLoadCredentialRejectsAmbientConnectionConfiguration(t *testing.T) {
	path := writeCredential(t, testCredential, 0o400)
	for _, name := range []string{"POSTGRES_DSN", "PGHOST", "PGSERVICEFILE", "PGREQUIREAUTH"} {
		t.Run(name, func(t *testing.T) {
			clearAmbientPostgresVariables(t)
			value := "fake-sensitive-value"
			t.Setenv(name, value)
			_, err := LoadCredential(DefaultRuntimeOptions(path, 4))
			if !errors.Is(err, ErrInvalidCredential) {
				t.Fatalf("LoadCredential error = %v, want ErrInvalidCredential", err)
			}
			if strings.Contains(err.Error(), value) {
				t.Fatalf("error leaked ambient value: %v", err)
			}
		})
	}
}

func TestValidateCredentialURI(t *testing.T) {
	valid := []string{
		testCredential,
		"postgres://worker:fake-password@192.0.2.10:5432/hecaton?sslmode=verify-full&sslrootcert=%2Frun%2Fca.pem",
	}
	for _, uri := range valid {
		if err := validateCredentialURI(uri, false); err != nil {
			t.Errorf("validateCredentialURI(%q): %v", uri, err)
		}
	}

	invalid := []string{
		"http://worker:fake-password@db.example.test/hecaton?sslmode=verify-full",
		"postgresql://db.example.test/hecaton?sslmode=verify-full",
		"postgresql://worker@db.example.test/hecaton?sslmode=verify-full",
		"postgresql://worker:@db.example.test/hecaton?sslmode=verify-full",
		"postgresql://worker:fake-password@/hecaton?sslmode=verify-full",
		"postgresql://worker:fake-password@db.example.test/?sslmode=verify-full",
		"postgresql://worker:fake-password@db.example.test/hecaton#fragment",
		"postgresql://worker:fake-password@db.example.test/hecaton",
		"postgresql://worker:fake-password@db.example.test/hecaton?sslmode=require",
		"postgresql://worker:fake-password@db.example.test/hecaton?sslmode=verify-full&sslmode=require",
		"postgresql://worker:fake-password@host1,host2/hecaton?sslmode=verify-full",
		"postgresql://worker:fake-password@db.example.test/hecaton?sslmode=verify-full&passfile=%2Frun%2Fpass",
		"postgresql://worker:fake-password@db.example.test/hecaton?sslmode=verify-full&service=prod",
		"postgresql://worker:fake-password@db.example.test/hecaton?sslmode=verify-full&host=other.example.test",
		"postgresql://worker:fake-password@db.example.test/hecaton?sslmode=verify-full&connect_timeout=60",
	}
	for _, uri := range invalid {
		if err := validateCredentialURI(uri, false); !errors.Is(err, ErrInvalidCredential) {
			t.Errorf("validateCredentialURI(%q) error = %v, want ErrInvalidCredential", uri, err)
		}
	}
}

func TestValidateCredentialURIAllowsOnlyExplicitDisposableLoopbackTLSDisable(t *testing.T) {
	for _, host := range []string{"localhost", "127.0.0.1", "[::1]"} {
		uri := fmt.Sprintf("postgresql://worker:fake-password@%s/hecaton?sslmode=disable", host)
		if err := validateCredentialURI(uri, true); err != nil {
			t.Errorf("explicit disposable loopback %s rejected: %v", host, err)
		}
		if err := validateCredentialURI(uri, false); !errors.Is(err, ErrInvalidCredential) {
			t.Errorf("non-disposable loopback %s error = %v, want ErrInvalidCredential", host, err)
		}
	}
	remote := "postgresql://worker:fake-password@192.0.2.10/hecaton?sslmode=disable"
	if err := validateCredentialURI(remote, true); !errors.Is(err, ErrInvalidCredential) {
		t.Fatalf("remote TLS disable error = %v, want ErrInvalidCredential", err)
	}
}

func writeCredential(t *testing.T, content string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "postgres-dsn")
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatalf("write credential: %v", err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod credential: %v", err)
	}
	return path
}

func clearAmbientPostgresVariables(t *testing.T) {
	t.Helper()
	for _, name := range ambientPostgresVariables {
		t.Setenv(name, "")
	}
}
