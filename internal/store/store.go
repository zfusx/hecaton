package store

import "github.com/zfusx/hecaton/internal/domain"

// Store is the persistence and local-workspace contract required by the
// single-node manager. Implementations must make each job mutation durable
// before returning and preserve per-job event sequence order.
type Store interface {
	Create(domain.Job) (domain.Job, bool, error)
	Get(string) (domain.Job, error)
	FindIdempotency(string, string) (domain.Job, bool, error)
	Update(string, func(*domain.Job) error) (domain.Job, error)
	Nonterminal() []domain.Job
	AppendEvent(domain.Event) error
	EventsAfter(string, uint64) ([]domain.Event, error)
	Workspace(string) (string, error)
	Probe() error
}

var _ Store = (*FileStore)(nil)
