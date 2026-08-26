package responses

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"
)

const maxCredentialBytes = 16 * 1024

var ErrInvalidCredential = errors.New("invalid Responses credential")

// Credential prevents accidental formatting of the direct-lane OpenAI API
// key. Only code in this package can construct the Authorization value.
type Credential struct {
	value string
}

func (Credential) String() string   { return "[REDACTED]" }
func (Credential) GoString() string { return "[REDACTED]" }

func (credential Credential) authorizationValue() string {
	return "Bearer " + credential.value
}

// LoadCredential reads one owner-only secret-manager projection. It never
// consults OPENAI_API_KEY or another Codex credential source.
func LoadCredential(path string) (Credential, error) {
	if path == "" || !filepath.IsAbs(path) {
		return Credential{}, fmt.Errorf("%w: credential file must be an absolute path", ErrInvalidCredential)
	}
	if value, _ := os.LookupEnv("RESPONSES_OPENAI_API_KEY"); value != "" {
		return Credential{}, fmt.Errorf("%w: ambient direct-lane credential is not allowed", ErrInvalidCredential)
	}

	beforeOpen, err := os.Lstat(path)
	if err != nil {
		return Credential{}, fmt.Errorf("%w: inspect credential file", ErrInvalidCredential)
	}
	if beforeOpen.Mode()&os.ModeSymlink != 0 || !beforeOpen.Mode().IsRegular() {
		return Credential{}, fmt.Errorf("%w: credential path must name a regular file directly", ErrInvalidCredential)
	}
	if beforeOpen.Mode().Perm()&0o400 == 0 || beforeOpen.Mode().Perm()&0o077 != 0 {
		return Credential{}, fmt.Errorf("%w: credential file permissions must be owner-readable with no group or world bits", ErrInvalidCredential)
	}

	file, err := os.Open(path)
	if err != nil {
		return Credential{}, fmt.Errorf("%w: open credential file", ErrInvalidCredential)
	}
	defer func() { _ = file.Close() }()
	afterOpen, err := file.Stat()
	if err != nil {
		return Credential{}, fmt.Errorf("%w: inspect opened credential file", ErrInvalidCredential)
	}
	if !afterOpen.Mode().IsRegular() || !os.SameFile(beforeOpen, afterOpen) {
		return Credential{}, fmt.Errorf("%w: credential file changed while opening", ErrInvalidCredential)
	}

	raw, err := io.ReadAll(io.LimitReader(file, maxCredentialBytes+1))
	if err != nil {
		return Credential{}, fmt.Errorf("%w: read credential file", ErrInvalidCredential)
	}
	defer clear(raw)
	if len(raw) > maxCredentialBytes {
		return Credential{}, fmt.Errorf("%w: credential exceeds %d bytes", ErrInvalidCredential, maxCredentialBytes)
	}
	if strings.HasSuffix(string(raw), "\r\n") {
		raw = raw[:len(raw)-2]
	} else if len(raw) > 0 && raw[len(raw)-1] == '\n' {
		raw = raw[:len(raw)-1]
	}
	if len(raw) == 0 || !utf8.Valid(raw) || strings.IndexByte(string(raw), 0) >= 0 ||
		strings.ContainsAny(string(raw), "\r\n") {
		return Credential{}, fmt.Errorf("%w: credential must be one nonempty UTF-8 line without NUL bytes", ErrInvalidCredential)
	}

	return Credential{value: string(raw)}, nil
}
