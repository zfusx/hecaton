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
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
)

// AppServer is an experimental, local-stdio Codex App Server adapter. Each
// Run owns a fresh process and ephemeral thread so protocol state is never
// shared across attempts.
type AppServer struct {
	opts      Options
	readyOnce sync.Once
	readyErr  error
}

func NewAppServer(opts Options) *AppServer {
	if opts.LineMaxBytes <= 0 {
		opts.LineMaxBytes = 1024 * 1024
	}
	if opts.ResultMaxBytes <= 0 {
		opts.ResultMaxBytes = 4 * 1024 * 1024
	}
	return &AppServer{opts: opts}
}

func (a *AppServer) Run(
	ctx context.Context,
	job domain.Job,
	workspace string,
	emit func(json.RawMessage) error,
) (string, error) {
	if err := os.MkdirAll(workspace, 0o700); err != nil {
		return "", fmt.Errorf("create workspace: %w", err)
	}

	cmd := exec.Command(a.opts.Bin,
		"app-server",
		"--strict-config",
		"--config", `approval_policy="never"`,
		"--config", `shell_environment_policy.inherit="core"`,
		"--stdio",
	)
	cmd.Env = codexEnvironment(os.Environ(), a.opts.CodexHome, a.opts.AuthMode)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return "", fmt.Errorf("open App Server stdin: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", fmt.Errorf("open App Server stdout: %w", err)
	}
	cmd.Stderr = newBoundedDiscard(64 * 1024)
	if err := cmd.Start(); err != nil {
		return "", fmt.Errorf("start App Server: %w", err)
	}

	stopKill := make(chan struct{})
	go terminateProcessGroupOnCancel(ctx, cmd.Process.Pid, stopKill)

	model := job.Model
	if model == "" {
		model = a.opts.DefaultModel
	}
	result, protocolErr := runAppServerProtocol(
		stdout,
		stdin,
		appServerTurn{Prompt: job.Prompt, Model: model, Sandbox: job.Sandbox, CWD: workspace},
		a.opts.LineMaxBytes,
		a.opts.ResultMaxBytes,
		emit,
	)
	_ = stdin.Close()
	// App Server is normally long-lived. This adapter deliberately owns one
	// process per attempt, so terminate it after the terminal turn or any error.
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()
	var waitErr error
	select {
	case waitErr = <-waited:
	case <-time.After(3 * time.Second):
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		waitErr = <-waited
	}
	close(stopKill)

	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if protocolErr != nil {
		return "", protocolErr
	}
	// SIGTERM is expected after a successful terminal notification. A process
	// that exited first with an error is still acceptable only when the complete
	// terminal result was already validated above.
	_ = waitErr
	return result, nil
}

func (a *AppServer) Ready() error {
	a.readyOnce.Do(func() {
		path, err := exec.LookPath(a.opts.Bin)
		if err != nil {
			a.readyErr = err
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, path, "app-server", "--help")
		// A capability probe never needs a model credential.
		cmd.Env = codexEnvironment(os.Environ(), a.opts.CodexHome, "subscription")
		cmd.Stdout = newBoundedDiscard(64 * 1024)
		cmd.Stderr = newBoundedDiscard(64 * 1024)
		if err := cmd.Run(); err != nil {
			a.readyErr = fmt.Errorf("App Server capability check: %w", err)
		}
	})
	return a.readyErr
}

type appServerTurn struct {
	Prompt  string
	Model   string
	Sandbox string
	CWD     string
}

type appServerMessage struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
	Result json.RawMessage `json:"result"`
	Error  *appServerError `json:"error"`
}

type appServerError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type appServerProtocol struct {
	encoder        *json.Encoder
	turn           appServerTurn
	resultMaxBytes int64
	emit           func(json.RawMessage) error
	stage          int
	result         string
	haveResult     bool
	deltaBytes     int64
}

func runAppServerProtocol(
	reader io.Reader,
	writer io.Writer,
	turn appServerTurn,
	lineMaxBytes int,
	resultMaxBytes int64,
	emit func(json.RawMessage) error,
) (string, error) {
	protocol := &appServerProtocol{
		encoder:        json.NewEncoder(writer),
		turn:           turn,
		resultMaxBytes: resultMaxBytes,
		emit:           emit,
	}
	if err := protocol.send(map[string]any{
		"id":     0,
		"method": "initialize",
		"params": map[string]any{
			"clientInfo": map[string]any{
				"name":    "hecaton",
				"title":   "Hecaton Gateway",
				"version": "0.1.0",
			},
		},
	}); err != nil {
		return "", err
	}

	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64*1024), lineMaxBytes)
	for scanner.Scan() {
		line := append([]byte(nil), scanner.Bytes()...)
		var message appServerMessage
		if err := json.Unmarshal(line, &message); err != nil {
			return "", fmt.Errorf("decode App Server message: %w", err)
		}
		if message.Method != "" && hasRPCID(message.ID) {
			return "", fmt.Errorf("App Server requested unsupported client method %q", message.Method)
		}
		if message.Method == "" {
			complete, err := protocol.handleResponse(message)
			if err != nil {
				return "", err
			}
			if complete {
				return protocol.result, nil
			}
			continue
		}
		if err := emit(json.RawMessage(line)); err != nil {
			return "", fmt.Errorf("persist App Server event: %w", err)
		}
		complete, err := protocol.handleNotification(message)
		if err != nil {
			return "", err
		}
		if complete {
			return protocol.result, nil
		}
	}
	if err := scanner.Err(); err != nil {
		return "", fmt.Errorf("read App Server protocol: %w", err)
	}
	return "", errors.New("App Server ended before turn completion")
}

func (p *appServerProtocol) handleResponse(message appServerMessage) (bool, error) {
	if !hasRPCID(message.ID) {
		return false, errors.New("App Server message has neither method nor id")
	}
	if message.Error != nil {
		return false, fmt.Errorf("App Server RPC error %d: %s", message.Error.Code, message.Error.Message)
	}
	switch strings.TrimSpace(string(message.ID)) {
	case "0":
		if p.stage != 0 || len(message.Result) == 0 {
			return false, errors.New("unexpected App Server initialize response")
		}
		p.stage = 1
		if err := p.send(map[string]any{"method": "initialized", "params": map[string]any{}}); err != nil {
			return false, err
		}
		params := map[string]any{
			"approvalPolicy": "never",
			"cwd":            p.turn.CWD,
			"ephemeral":      true,
			"sandbox":        p.turn.Sandbox,
		}
		if p.turn.Model != "" {
			params["model"] = p.turn.Model
		}
		return false, p.send(map[string]any{"id": 1, "method": "thread/start", "params": params})
	case "1":
		if p.stage != 1 {
			return false, errors.New("unexpected App Server thread response")
		}
		var response struct {
			Thread struct {
				ID string `json:"id"`
			} `json:"thread"`
		}
		if err := json.Unmarshal(message.Result, &response); err != nil || response.Thread.ID == "" {
			return false, errors.New("App Server thread response is missing thread id")
		}
		p.stage = 2
		return false, p.send(map[string]any{
			"id":     2,
			"method": "turn/start",
			"params": map[string]any{
				"threadId": response.Thread.ID,
				"input":    []map[string]any{{"type": "text", "text": p.turn.Prompt}},
			},
		})
	case "2":
		if p.stage != 2 || len(message.Result) == 0 {
			return false, errors.New("unexpected App Server turn response")
		}
		p.stage = 3
		return false, nil
	default:
		return false, fmt.Errorf("unexpected App Server response id %s", message.ID)
	}
}

func (p *appServerProtocol) handleNotification(message appServerMessage) (bool, error) {
	switch message.Method {
	case "item/agentMessage/delta":
		var params struct {
			Delta string `json:"delta"`
		}
		if err := json.Unmarshal(message.Params, &params); err != nil {
			return false, fmt.Errorf("decode App Server text delta: %w", err)
		}
		p.deltaBytes += int64(len(params.Delta))
		if p.deltaBytes > p.resultMaxBytes {
			return false, errors.New("App Server result exceeds size limit")
		}
	case "item/completed":
		var params struct {
			Item appServerItem `json:"item"`
		}
		if err := json.Unmarshal(message.Params, &params); err != nil {
			return false, fmt.Errorf("decode App Server completed item: %w", err)
		}
		if params.Item.Type == "agentMessage" {
			if err := p.setResult(params.Item.Text); err != nil {
				return false, err
			}
		}
	case "error":
		var params struct {
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
			WillRetry bool `json:"willRetry"`
		}
		if err := json.Unmarshal(message.Params, &params); err != nil {
			return false, fmt.Errorf("decode App Server error notification: %w", err)
		}
		if !params.WillRetry {
			return false, fmt.Errorf("App Server turn error: %s", params.Error.Message)
		}
	case "turn/completed":
		var params struct {
			Turn struct {
				Status string          `json:"status"`
				Error  *appServerError `json:"error"`
				Items  []appServerItem `json:"items"`
			} `json:"turn"`
		}
		if err := json.Unmarshal(message.Params, &params); err != nil {
			return false, fmt.Errorf("decode App Server completed turn: %w", err)
		}
		for _, item := range params.Turn.Items {
			if item.Type == "agentMessage" {
				if err := p.setResult(item.Text); err != nil {
					return false, err
				}
			}
		}
		if params.Turn.Status != "completed" {
			message := params.Turn.Status
			if params.Turn.Error != nil && params.Turn.Error.Message != "" {
				message = params.Turn.Error.Message
			}
			return false, fmt.Errorf("App Server turn did not complete: %s", message)
		}
		if !p.haveResult {
			return false, errors.New("App Server completed without an agent message")
		}
		return true, nil
	}
	return false, nil
}

type appServerItem struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

func (p *appServerProtocol) setResult(result string) error {
	if int64(len(result)) > p.resultMaxBytes {
		return errors.New("App Server result exceeds size limit")
	}
	p.result = result
	p.haveResult = true
	return nil
}

func (p *appServerProtocol) send(message any) error {
	if err := p.encoder.Encode(message); err != nil {
		return fmt.Errorf("write App Server protocol: %w", err)
	}
	return nil
}

func hasRPCID(id json.RawMessage) bool {
	trimmed := strings.TrimSpace(string(id))
	return trimmed != "" && trimmed != "null"
}

func terminateProcessGroupOnCancel(ctx context.Context, pid int, done <-chan struct{}) {
	select {
	case <-ctx.Done():
		_ = syscall.Kill(-pid, syscall.SIGTERM)
		select {
		case <-time.After(3 * time.Second):
			_ = syscall.Kill(-pid, syscall.SIGKILL)
		case <-done:
		}
	case <-done:
	}
}
