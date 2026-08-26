package runner

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
)

type Options struct {
	Bin            string
	CodexHome      string
	DefaultModel   string
	AuthMode       string
	LineMaxBytes   int
	ResultMaxBytes int64
}

type Codex struct {
	opts Options
}

func New(opts Options) *Codex {
	if opts.ResultMaxBytes <= 0 {
		opts.ResultMaxBytes = 4 * 1024 * 1024
	}
	return &Codex{opts: opts}
}

func (c *Codex) Run(
	ctx context.Context,
	job domain.Job,
	workspace string,
	emit func(json.RawMessage) error,
) (string, error) {
	if err := os.MkdirAll(workspace, 0o700); err != nil {
		return "", fmt.Errorf("create workspace: %w", err)
	}
	resultPath := filepath.Join(filepath.Dir(workspace), "last-message.txt")
	args := []string{
		"exec",
		"--strict-config",
		"--config", `approval_policy="never"`,
		"--config", `shell_environment_policy.inherit="core"`,
		"--ignore-user-config",
		"--sandbox", job.Sandbox,
		"--cd", workspace,
		"--skip-git-repo-check",
		"--ephemeral",
		"--color", "never",
		"--json",
		"--output-last-message", resultPath,
	}
	model := job.Model
	if model == "" {
		model = c.opts.DefaultModel
	}
	if model != "" {
		args = append(args, "--model", model)
	}
	args = append(args, "-")

	cmd := exec.Command(c.opts.Bin, args...)
	cmd.Env = codexEnvironment(os.Environ(), c.opts.CodexHome, c.opts.AuthMode)
	cmd.Stdin = strings.NewReader(job.Prompt)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", fmt.Errorf("open Codex stdout: %w", err)
	}
	cmd.Stderr = newBoundedDiscard(64 * 1024)
	if err := cmd.Start(); err != nil {
		return "", fmt.Errorf("start Codex: %w", err)
	}

	stopKill := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
			select {
			case <-time.After(3 * time.Second):
				_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			case <-stopKill:
			}
		case <-stopKill:
		}
	}()

	scanErr := scanJSONL(stdout, c.opts.LineMaxBytes, emit)
	if scanErr != nil {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
	}
	waitErr := cmd.Wait()
	close(stopKill)
	if scanErr != nil {
		return "", scanErr
	}
	// A cooperative child may handle SIGTERM and exit successfully. Cancellation
	// still owns the attempt outcome; never continue to a missing or stale result
	// file merely because Wait returned nil.
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if waitErr != nil {
		return "", fmt.Errorf("Codex exited unsuccessfully: %w", waitErr)
	}
	resultFile, err := os.Open(resultPath)
	if err != nil {
		return "", fmt.Errorf("read Codex result: %w", err)
	}
	defer resultFile.Close()
	_ = os.Remove(resultPath)
	result, err := io.ReadAll(io.LimitReader(resultFile, c.opts.ResultMaxBytes+1))
	if err != nil {
		return "", fmt.Errorf("read Codex result: %w", err)
	}
	if int64(len(result)) > c.opts.ResultMaxBytes {
		return "", errors.New("Codex result exceeds size limit")
	}
	return string(result), nil
}

func (c *Codex) Ready() error {
	_, err := exec.LookPath(c.opts.Bin)
	return err
}

func scanJSONL(reader io.Reader, max int, emit func(json.RawMessage) error) error {
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64*1024), max)
	for scanner.Scan() {
		line := append([]byte(nil), scanner.Bytes()...)
		if !json.Valid(line) {
			line = []byte(`{"message":"Codex emitted invalid JSONL"}`)
		}
		if err := emit(json.RawMessage(line)); err != nil {
			return fmt.Errorf("persist Codex event: %w", err)
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read Codex events: %w", err)
	}
	return nil
}

func codexEnvironment(current []string, codexHome, authMode string) []string {
	allowed := map[string]bool{
		"ALL_PROXY":     true,
		"HTTPS_PROXY":   true,
		"HTTP_PROXY":    true,
		"LANG":          true,
		"LC_ALL":        true,
		"LC_CTYPE":      true,
		"NO_PROXY":      true,
		"PATH":          true,
		"SSL_CERT_DIR":  true,
		"SSL_CERT_FILE": true,
		"TZ":            true,
		"all_proxy":     true,
		"https_proxy":   true,
		"http_proxy":    true,
		"no_proxy":      true,
	}
	if authMode == "api" {
		allowed["OPENAI_API_KEY"] = true
	}

	environment := []string{"HOME=" + codexHome, "CODEX_HOME=" + codexHome}
	seen := map[string]bool{"HOME": true, "CODEX_HOME": true}
	for _, item := range current {
		key, _, ok := strings.Cut(item, "=")
		if !ok || !allowed[key] || seen[key] {
			continue
		}
		environment = append(environment, item)
		seen[key] = true
	}
	if !seen["PATH"] {
		environment = append(environment, "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin")
	}
	if !seen["LANG"] && !seen["LC_ALL"] {
		environment = append(environment, "LANG=C.UTF-8")
	}
	return environment
}

type boundedDiscard struct {
	remaining int
}

func newBoundedDiscard(max int) *boundedDiscard {
	return &boundedDiscard{remaining: max}
}

func (b *boundedDiscard) Write(p []byte) (int, error) {
	original := len(p)
	if b.remaining > 0 {
		kept := len(p)
		if kept > b.remaining {
			kept = b.remaining
		}
		b.remaining -= kept
	}
	return original, nil
}
