package store

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
)

const (
	createJournalVersion   = 1
	createJournalHeader    = 4 + sha256.Size
	createJournalMaxRecord = 16 << 20
	createJournalGroupWait = 2 * time.Millisecond
)

type createJournalRecord struct {
	Version int          `json:"version"`
	Job     persistedJob `json:"job"`
}

type createJournalRequest struct {
	frame []byte
	done  chan error
}

type createJournal struct {
	path string

	mu      sync.Mutex
	pending []*createJournalRequest
	syncing bool
	failed  error
}

func newCreateJournal(path string) *createJournal {
	return &createJournal{path: path}
}

func (j *createJournal) Commit(job domain.Job) error {
	frame, err := encodeCreateJournalFrame(job)
	if err != nil {
		return err
	}
	request := &createJournalRequest{frame: frame, done: make(chan error, 1)}
	j.mu.Lock()
	if j.failed != nil {
		err := j.failed
		j.mu.Unlock()
		return err
	}
	j.pending = append(j.pending, request)
	leader := !j.syncing
	if leader {
		j.syncing = true
	}
	j.mu.Unlock()
	if leader {
		go j.flush()
	}
	return <-request.done
}

func (j *createJournal) Err() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.failed
}

func (j *createJournal) flush() {
	for {
		time.Sleep(createJournalGroupWait)
		j.mu.Lock()
		batch := j.pending
		j.pending = nil
		j.mu.Unlock()

		err := j.appendAndSync(batch)
		for _, request := range batch {
			request.done <- err
		}

		j.mu.Lock()
		if err != nil {
			j.failed = err
			remaining := j.pending
			j.pending = nil
			j.syncing = false
			j.mu.Unlock()
			for _, request := range remaining {
				request.done <- err
			}
			return
		}
		if len(j.pending) == 0 {
			j.syncing = false
			j.mu.Unlock()
			return
		}
		j.mu.Unlock()
	}
}

func (j *createJournal) appendAndSync(batch []*createJournalRequest) error {
	if len(batch) == 0 {
		return nil
	}
	_, statErr := os.Stat(j.path)
	created := errors.Is(statErr, os.ErrNotExist)
	file, err := os.OpenFile(j.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("open create journal: %w", err)
	}
	for _, request := range batch {
		if err := writeAll(file, request.frame); err != nil {
			_ = file.Close()
			return fmt.Errorf("append create journal: %w", err)
		}
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("sync create journal: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close create journal: %w", err)
	}
	if created {
		if err := syncDirectory(filepath.Dir(j.path)); err != nil {
			return fmt.Errorf("sync create journal directory: %w", err)
		}
	}
	return nil
}

func encodeCreateJournalFrame(job domain.Job) ([]byte, error) {
	record := createJournalRecord{
		Version: createJournalVersion,
		Job:     persistedJob{Job: job, RequestHash: job.RequestHash},
	}
	payload, err := json.Marshal(record)
	if err != nil {
		return nil, fmt.Errorf("encode create journal: %w", err)
	}
	if len(payload) > createJournalMaxRecord {
		return nil, fmt.Errorf("create journal record is %d bytes; maximum is %d", len(payload), createJournalMaxRecord)
	}
	frame := make([]byte, createJournalHeader+len(payload))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(payload)))
	checksum := sha256.Sum256(payload)
	copy(frame[4:createJournalHeader], checksum[:])
	copy(frame[createJournalHeader:], payload)
	return frame, nil
}

func readCreateJournal(path string) ([]domain.Job, error) {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("open create journal: %w", err)
	}
	defer file.Close()
	jobs := make([]domain.Job, 0)
	for recordIndex := 0; ; recordIndex++ {
		header := make([]byte, createJournalHeader)
		_, err := io.ReadFull(file, header)
		if errors.Is(err, io.EOF) {
			return jobs, nil
		}
		if err != nil {
			return nil, fmt.Errorf("read create journal record %d header: %w", recordIndex, err)
		}
		length := binary.BigEndian.Uint32(header[:4])
		if length == 0 || length > createJournalMaxRecord {
			return nil, fmt.Errorf("create journal record %d has invalid length %d", recordIndex, length)
		}
		payload := make([]byte, int(length))
		if _, err := io.ReadFull(file, payload); err != nil {
			return nil, fmt.Errorf("read create journal record %d payload: %w", recordIndex, err)
		}
		checksum := sha256.Sum256(payload)
		if !equalBytes(checksum[:], header[4:createJournalHeader]) {
			return nil, fmt.Errorf("create journal record %d checksum mismatch", recordIndex)
		}
		var record createJournalRecord
		if err := json.Unmarshal(payload, &record); err != nil {
			return nil, fmt.Errorf("decode create journal record %d: %w", recordIndex, err)
		}
		if record.Version != createJournalVersion {
			return nil, fmt.Errorf("create journal record %d has unsupported version %d", recordIndex, record.Version)
		}
		record.Job.Job.RequestHash = record.Job.RequestHash
		jobs = append(jobs, record.Job.Job)
	}
}

func writeAll(writer io.Writer, data []byte) error {
	for len(data) > 0 {
		written, err := writer.Write(data)
		if err != nil {
			return err
		}
		if written == 0 {
			return io.ErrShortWrite
		}
		data = data[written:]
	}
	return nil
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

func equalBytes(left, right []byte) bool {
	if len(left) != len(right) {
		return false
	}
	var difference byte
	for index := range left {
		difference |= left[index] ^ right[index]
	}
	return difference == 0
}
