package service

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

func TestAttemptWorkspaceRootScopesAttemptAndGeneration(t *testing.T) {
	dataDir := t.TempDir()
	provider, err := NewAttemptWorkspaceRoot(dataDir)
	if err != nil {
		t.Fatalf("NewAttemptWorkspaceRoot: %v", err)
	}
	jobID := "0123456789abcdef0123456789abcdef"
	workspace, err := provider.AttemptWorkspace(context.Background(), jobID, 2, 7)
	if err != nil {
		t.Fatalf("AttemptWorkspace: %v", err)
	}
	want := filepath.Join(dataDir, "workspaces", jobID, "attempt-2-generation-7", "worktree")
	if workspace != want {
		t.Fatalf("workspace = %q, want %q", workspace, want)
	}
}

func TestAttemptWorkspaceRootRejectsUnsafeInputs(t *testing.T) {
	if _, err := NewAttemptWorkspaceRoot(""); err == nil {
		t.Fatal("NewAttemptWorkspaceRoot accepted empty root")
	}
	if _, err := NewAttemptWorkspaceRoot(string(filepath.Separator)); err == nil {
		t.Fatal("NewAttemptWorkspaceRoot accepted filesystem root")
	}
	provider, err := NewAttemptWorkspaceRoot(t.TempDir())
	if err != nil {
		t.Fatalf("NewAttemptWorkspaceRoot: %v", err)
	}
	tests := []struct {
		name       string
		jobID      string
		attempt    uint32
		generation uint64
	}{
		{"path traversal", "../../escape", 1, 1},
		{"wrong length", "0123", 1, 1},
		{"non hex", "gggggggggggggggggggggggggggggggg", 1, 1},
		{"zero attempt", "0123456789abcdef0123456789abcdef", 0, 1},
		{"zero generation", "0123456789abcdef0123456789abcdef", 1, 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := provider.AttemptWorkspace(context.Background(), test.jobID, test.attempt, test.generation); err == nil {
				t.Fatal("AttemptWorkspace accepted unsafe input")
			}
		})
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := provider.AttemptWorkspace(canceled, "0123456789abcdef0123456789abcdef", 1, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled error = %v, want context.Canceled", err)
	}
}
