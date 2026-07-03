// Package disklog is a durable storage.Engine: a write-ahead log (WAL)
// in front of an in-memory index, with snapshot + compaction.
//
// Design (a deliberately small log-structured engine):
//
//   - Every mutation is appended to the WAL first, then applied to an
//     embedded memstore that serves all reads at memory speed.
//   - On open, the engine loads the latest snapshot (if any) and replays
//     the WAL tail. A torn final record — a crash mid-append — is
//     detected via per-record CRC and safely truncated.
//   - When the WAL grows past CompactEvery records, the engine writes a
//     new snapshot (same record format) and truncates the log.
//
// Durability is tunable: SyncEvery=1 fsyncs each write (slow, strongest),
// 0 leaves flushing to the OS (fast, may lose the last few writes on a
// power failure — the same trade-off as MySQL with relaxed flushing).
package disklog

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"graphcache/internal/model"
	"graphcache/internal/storage/memstore"
)

const (
	walName             = "graphcache.wal"
	snapName            = "graphcache.snap"
	snapTmpName         = "graphcache.snap.tmp"
	defaultCompactEvery = 1_000_000
)

// Options tunes durability and compaction.
type Options struct {
	// SyncEvery fsyncs the WAL after this many writes. 0 disables explicit
	// fsync; 1 syncs every write.
	SyncEvery int
	// CompactEvery snapshots + truncates the WAL after this many appended
	// records. 0 uses the default (1M).
	CompactEvery int
}

// Store implements storage.Engine with durability.
type Store struct {
	mu   sync.Mutex // serializes WAL appends and compaction
	dir  string
	opts Options

	wal        *os.File
	walWriter  *bufio.Writer
	walRecords int
	sinceSync  int
	enc        encoder

	index *memstore.Store // serves all reads
}

// Open loads (or creates) a disklog store in dir.
func Open(dir string, opts Options) (*Store, error) {
	if opts.CompactEvery <= 0 {
		opts.CompactEvery = defaultCompactEvery
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("disklog: create dir: %w", err)
	}
	s := &Store{dir: dir, opts: opts, index: memstore.New()}

	// 1. Load snapshot if present.
	if err := s.replayFile(filepath.Join(dir, snapName), false); err != nil {
		return nil, err
	}
	// 2. Replay WAL tail, truncating a torn final record if found.
	if err := s.replayFile(filepath.Join(dir, walName), true); err != nil {
		return nil, err
	}
	// 3. Open WAL for appending.
	wal, err := os.OpenFile(filepath.Join(dir, walName), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("disklog: open wal: %w", err)
	}
	s.wal = wal
	s.walWriter = bufio.NewWriterSize(wal, 1<<20)
	// If the process died with an oversized WAL, compact it now so the
	// equality-based trigger in append stays reachable.
	if s.walRecords >= opts.CompactEvery {
		if err := s.Compact(); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// replayFile applies every record in path to the index. When truncateTorn
// is true, a corrupt tail is truncated in place (crash recovery for the
// WAL); otherwise corruption is a hard error (snapshots must be intact).
func (s *Store) replayFile(path string, truncateTorn bool) error {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("disklog: open %s: %w", path, err)
	}
	defer f.Close()

	br := bufio.NewReaderSize(f, 1<<20)
	var validBytes int64
	for {
		payload, err := readFramed(br)
		if errors.Is(err, io.EOF) {
			break
		}
		if errors.Is(err, errCorrupt) {
			if !truncateTorn {
				return fmt.Errorf("disklog: snapshot %s is corrupt", path)
			}
			if terr := os.Truncate(path, validBytes); terr != nil {
				return fmt.Errorf("disklog: truncate torn wal: %w", terr)
			}
			break
		}
		if err != nil {
			return fmt.Errorf("disklog: read %s: %w", path, err)
		}
		rec, derr := decodeRecord(payload)
		if derr != nil {
			if !truncateTorn {
				return fmt.Errorf("disklog: snapshot %s is corrupt", path)
			}
			if terr := os.Truncate(path, validBytes); terr != nil {
				return fmt.Errorf("disklog: truncate torn wal: %w", terr)
			}
			break
		}
		s.apply(rec)
		validBytes += int64(8 + len(payload))
		if truncateTorn {
			s.walRecords++
		}
	}
	return nil
}

func (s *Store) apply(r record) {
	switch r.op {
	case opObjectPut:
		_ = s.index.ObjectPut(r.obj)
	case opObjectDelete:
		_ = s.index.ObjectDelete(r.objID)
	case opAssocPut:
		_ = s.index.AssocPut(r.assoc)
	case opAssocDelete:
		_, _ = s.index.AssocDelete(r.id1, r.atype, r.id2)
	}
}

// append logs a record durably, then applies it to the in-memory index.
// WAL-first ordering (and applying under the same lock, so WAL order ==
// apply order) means recovery always reproduces exactly the state the
// index had: the log is the truth.
func (s *Store) append(r record) error {
	s.mu.Lock()
	payload := s.enc.encode(r)
	if err := writeFramed(s.walWriter, payload); err != nil {
		s.mu.Unlock()
		return fmt.Errorf("disklog: append: %w", err)
	}
	s.walRecords++
	s.sinceSync++
	if s.opts.SyncEvery > 0 && s.sinceSync >= s.opts.SyncEvery {
		if err := s.walWriter.Flush(); err != nil {
			s.mu.Unlock()
			return err
		}
		if err := s.wal.Sync(); err != nil {
			s.mu.Unlock()
			return err
		}
		s.sinceSync = 0
	}
	s.apply(r)
	// Equality (not >=) so exactly one writer triggers each compaction.
	needCompact := s.walRecords == s.opts.CompactEvery
	s.mu.Unlock()

	if needCompact {
		return s.Compact()
	}
	return nil
}

// Compact writes a snapshot of the current state and truncates the WAL.
func (s *Store) Compact() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.walWriter.Flush(); err != nil {
		return err
	}

	tmp := filepath.Join(s.dir, snapTmpName)
	f, err := os.Create(tmp)
	if err != nil {
		return fmt.Errorf("disklog: snapshot: %w", err)
	}
	bw := bufio.NewWriterSize(f, 1<<20)
	var enc encoder
	var werr error
	s.index.ForEachObject(func(o model.Object) bool {
		if werr = writeFramed(bw, enc.encode(record{op: opObjectPut, obj: o})); werr != nil {
			return false
		}
		return true
	})
	if werr == nil {
		s.index.ForEachAssoc(func(a model.Assoc) bool {
			if werr = writeFramed(bw, enc.encode(record{op: opAssocPut, assoc: a})); werr != nil {
				return false
			}
			return true
		})
	}
	if werr == nil {
		werr = bw.Flush()
	}
	if werr == nil {
		werr = f.Sync()
	}
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("disklog: snapshot: %w", werr)
	}
	// Atomic rename, then reset the WAL.
	if err := os.Rename(tmp, filepath.Join(s.dir, snapName)); err != nil {
		return fmt.Errorf("disklog: snapshot rename: %w", err)
	}
	if err := s.wal.Truncate(0); err != nil {
		return fmt.Errorf("disklog: wal truncate: %w", err)
	}
	if _, err := s.wal.Seek(0, io.SeekStart); err != nil {
		return err
	}
	s.walWriter.Reset(s.wal)
	s.walRecords = 0
	return nil
}

// --- storage.Engine: reads delegate to the in-memory index ---

func (s *Store) ObjectGet(id model.ObjectID) (model.Object, bool, error) {
	return s.index.ObjectGet(id)
}

func (s *Store) AssocGet(id1 model.ObjectID, at model.AssocType, id2 model.ObjectID) (model.Assoc, bool, error) {
	return s.index.AssocGet(id1, at, id2)
}

func (s *Store) AssocRange(id1 model.ObjectID, at model.AssocType, offset, limit int) ([]model.Assoc, error) {
	return s.index.AssocRange(id1, at, offset, limit)
}

func (s *Store) AssocTimeRange(id1 model.ObjectID, at model.AssocType, tmin, tmax int64, limit int) ([]model.Assoc, error) {
	return s.index.AssocTimeRange(id1, at, tmin, tmax, limit)
}

func (s *Store) AssocCount(id1 model.ObjectID, at model.AssocType) (int, error) {
	return s.index.AssocCount(id1, at)
}

func (s *Store) MaxObjectID() (model.ObjectID, error) {
	return s.index.MaxObjectID()
}

// --- storage.Engine: writes go through the WAL ---

func (s *Store) ObjectPut(obj model.Object) error {
	return s.append(record{op: opObjectPut, obj: obj})
}

func (s *Store) ObjectDelete(id model.ObjectID) error {
	return s.append(record{op: opObjectDelete, objID: id})
}

func (s *Store) AssocPut(a model.Assoc) error {
	return s.append(record{op: opAssocPut, assoc: a})
}

func (s *Store) AssocDelete(id1 model.ObjectID, at model.AssocType, id2 model.ObjectID) (bool, error) {
	// Check existence first so the WAL only records real deletions.
	_, ok, err := s.index.AssocGet(id1, at, id2)
	if err != nil || !ok {
		return false, err
	}
	if err := s.append(record{op: opAssocDelete, id1: id1, atype: at, id2: id2}); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.walWriter.Flush(); err != nil {
		return err
	}
	if err := s.wal.Sync(); err != nil {
		return err
	}
	return s.wal.Close()
}
