package responses

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const fakeCredential = "fake-hecaton-responses-credential"

func TestLoadCredentialAcceptsExactOwnerOnlyProjection(t *testing.T) {
	t.Setenv("RESPONSES_OPENAI_API_KEY", "")
	t.Setenv("OPENAI_API_KEY", "must-not-be-selected")
	for _, mode := range []os.FileMode{0o400, 0o600} {
		for _, suffix := range []string{"", "\n", "\r\n"} {
			t.Run(fmt.Sprintf("mode-%o-suffix-%q", mode, suffix), func(t *testing.T) {
				path := writeCredential(t, fakeCredential+suffix, mode)
				credential, err := LoadCredential(path)
				if err != nil {
					t.Fatalf("LoadCredential: %v", err)
				}
				if got := credential.authorizationValue(); got != "Bearer "+fakeCredential {
					t.Fatalf("authorization value did not preserve the projected credential")
				}
				for _, formatted := range []string{
					fmt.Sprint(credential), fmt.Sprintf("%+v", credential), fmt.Sprintf("%#v", credential),
				} {
					if formatted != "[REDACTED]" {
						t.Fatalf("formatted credential = %q, want redaction", formatted)
					}
				}
			})
		}
	}
}

func TestLoadCredentialRejectsUnsafePathAndModeWithoutLeakingPath(t *testing.T) {
	t.Setenv("RESPONSES_OPENAI_API_KEY", "")
	unsafePath := filepath.Join(t.TempDir(), "sensitive-credential-name")
	if _, err := LoadCredential(unsafePath); !errors.Is(err, ErrInvalidCredential) || strings.Contains(err.Error(), unsafePath) {
		t.Fatalf("missing path error = %v", err)
	}
	if _, err := LoadCredential("relative-secret"); !errors.Is(err, ErrInvalidCredential) {
		t.Fatalf("relative path error = %v", err)
	}

	for _, mode := range []os.FileMode{0o000, 0o440, 0o404, 0o644} {
		t.Run(fmt.Sprintf("mode-%o", mode), func(t *testing.T) {
			path := writeCredential(t, fakeCredential, mode)
			if _, err := LoadCredential(path); !errors.Is(err, ErrInvalidCredential) || strings.Contains(err.Error(), path) {
				t.Fatalf("unsafe mode error = %v", err)
			}
		})
	}

	directory := t.TempDir()
	if _, err := LoadCredential(directory); !errors.Is(err, ErrInvalidCredential) || strings.Contains(err.Error(), directory) {
		t.Fatalf("directory error = %v", err)
	}
	target := writeCredential(t, fakeCredential, 0o400)
	link := filepath.Join(t.TempDir(), "credential-link")
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if _, err := LoadCredential(link); !errors.Is(err, ErrInvalidCredential) || strings.Contains(err.Error(), link) {
		t.Fatalf("symlink error = %v", err)
	}
}

func TestLoadCredentialRejectsUnsafeContentWithoutLeakingIt(t *testing.T) {
	t.Setenv("RESPONSES_OPENAI_API_KEY", "")
	tests := map[string]string{
		"empty":         "",
		"double LF":     fakeCredential + "\n\n",
		"bare CR":       fakeCredential + "\r",
		"embedded LF":   "first\nsecond",
		"NUL":           fakeCredential + "\x00",
		"invalid UTF-8": string([]byte{0xff, 0xfe}),
		"oversized":     strings.Repeat("x", maxCredentialBytes+1),
	}
	for name, content := range tests {
		t.Run(name, func(t *testing.T) {
			path := writeCredential(t, content, 0o400)
			_, err := LoadCredential(path)
			if !errors.Is(err, ErrInvalidCredential) {
				t.Fatalf("LoadCredential error = %v, want ErrInvalidCredential", err)
			}
			if content != "" && strings.Contains(err.Error(), content) {
				t.Fatalf("error leaked credential content")
			}
		})
	}
}

func TestLoadCredentialRejectsAmbientDirectCredentialWithoutLeakingIt(t *testing.T) {
	path := writeCredential(t, fakeCredential, 0o400)
	ambient := "fake-ambient-value-that-must-not-leak"
	t.Setenv("RESPONSES_OPENAI_API_KEY", ambient)
	_, err := LoadCredential(path)
	if !errors.Is(err, ErrInvalidCredential) {
		t.Fatalf("LoadCredential error = %v, want ErrInvalidCredential", err)
	}
	if strings.Contains(err.Error(), ambient) {
		t.Fatalf("error leaked ambient credential")
	}
}

func writeCredential(t *testing.T, content string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "responses-api-key")
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatalf("write credential: %v", err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod credential: %v", err)
	}
	return path
}
