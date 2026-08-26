package service

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
)

// AttemptWorkspaceRoot provides machine-local execution directories when the
// authoritative job and queue state lives in PostgreSQL.
type AttemptWorkspaceRoot struct {
	root string
}

func NewAttemptWorkspaceRoot(dataDir string) (*AttemptWorkspaceRoot, error) {
	if dataDir == "" {
		return nil, errors.New("attempt workspace requires a data directory")
	}
	absolute, err := filepath.Abs(dataDir)
	if err != nil {
		return nil, fmt.Errorf("resolve attempt workspace root: %w", err)
	}
	if absolute == string(filepath.Separator) {
		return nil, errors.New("attempt workspace data directory cannot be the filesystem root")
	}
	return &AttemptWorkspaceRoot{root: filepath.Join(absolute, "workspaces")}, nil
}

func (provider *AttemptWorkspaceRoot) AttemptWorkspace(ctx context.Context, jobID string, attempt uint32, generation uint64) (string, error) {
	if provider == nil || provider.root == "" {
		return "", errors.New("attempt workspace provider is not initialized")
	}
	if ctx == nil {
		return "", errors.New("attempt workspace requires a context")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	decoded, err := hex.DecodeString(jobID)
	if err != nil || len(decoded) != 16 || len(jobID) != 32 {
		return "", errors.New("attempt workspace requires a 32-character hexadecimal job id")
	}
	if attempt == 0 || generation == 0 {
		return "", errors.New("attempt workspace requires positive attempt and generation")
	}
	attemptDir := fmt.Sprintf("attempt-%d-generation-%d", attempt, generation)
	return filepath.Join(provider.root, jobID, attemptDir, "worktree"), nil
}
