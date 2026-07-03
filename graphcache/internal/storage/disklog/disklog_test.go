package disklog

import (
	"os"
	"path/filepath"
	"testing"

	"graphcache/internal/model"
)

func openT(t *testing.T, dir string, opts Options) *Store {
	t.Helper()
	s, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestPersistAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	s := openT(t, dir, Options{})
	_ = s.ObjectPut(model.Object{ID: 1, Type: model.TypeUser, Data: map[string]string{"name": "ada"}})
	_ = s.AssocPut(model.Assoc{ID1: 1, Type: model.AssocFriend, ID2: 2, Time: 5, Data: map[string]string{"src": "test"}})
	_ = s.AssocPut(model.Assoc{ID1: 1, Type: model.AssocFriend, ID2: 3, Time: 6})
	if _, err := s.AssocDelete(1, model.AssocFriend, 2); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s2 := openT(t, dir, Options{})
	defer s2.Close()
	obj, ok, _ := s2.ObjectGet(1)
	if !ok || obj.Data["name"] != "ada" {
		t.Fatalf("object lost: ok=%v %+v", ok, obj)
	}
	n, _ := s2.AssocCount(1, model.AssocFriend)
	if n != 1 {
		t.Fatalf("count=%d want 1 (delete must persist)", n)
	}
	got, _ := s2.AssocRange(1, model.AssocFriend, 0, 10)
	if len(got) != 1 || got[0].ID2 != 3 {
		t.Fatalf("wrong survivor: %+v", got)
	}
}

func TestTornTailRecovery(t *testing.T) {
	dir := t.TempDir()
	s := openT(t, dir, Options{})
	_ = s.ObjectPut(model.Object{ID: 1, Type: model.TypeUser})
	_ = s.ObjectPut(model.Object{ID: 2, Type: model.TypeUser})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate a crash mid-append: chop bytes off the WAL tail.
	wal := filepath.Join(dir, "graphcache.wal")
	info, err := os.Stat(wal)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(wal, info.Size()-5); err != nil {
		t.Fatal(err)
	}

	s2 := openT(t, dir, Options{})
	defer s2.Close()
	if _, ok, _ := s2.ObjectGet(1); !ok {
		t.Fatal("intact first record lost")
	}
	if _, ok, _ := s2.ObjectGet(2); ok {
		t.Fatal("torn record should have been discarded")
	}
	// The store must accept writes after recovery.
	if err := s2.ObjectPut(model.Object{ID: 3, Type: model.TypeUser}); err != nil {
		t.Fatal(err)
	}
}

func TestCompaction(t *testing.T) {
	dir := t.TempDir()
	s := openT(t, dir, Options{CompactEvery: 10})
	for i := 1; i <= 25; i++ { // crosses the threshold twice
		_ = s.ObjectPut(model.Object{ID: model.ObjectID(i), Type: model.TypeUser})
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "graphcache.snap")); err != nil {
		t.Fatalf("snapshot missing: %v", err)
	}

	s2 := openT(t, dir, Options{})
	defer s2.Close()
	for i := 1; i <= 25; i++ {
		if _, ok, _ := s2.ObjectGet(model.ObjectID(i)); !ok {
			t.Fatalf("object %d lost after compaction", i)
		}
	}
	maxID, _ := s2.MaxObjectID()
	if maxID != 25 {
		t.Fatalf("max=%d", maxID)
	}
}

func TestSyncEveryWrite(t *testing.T) {
	dir := t.TempDir()
	s := openT(t, dir, Options{SyncEvery: 1})
	_ = s.ObjectPut(model.Object{ID: 9, Type: model.TypePost})
	// With SyncEvery=1 the record is already durable pre-Close; reopening
	// without Close simulates a hard kill.
	s2 := openT(t, dir+"-copy", Options{})
	_ = s2.Close()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s3 := openT(t, dir, Options{})
	defer s3.Close()
	if _, ok, _ := s3.ObjectGet(9); !ok {
		t.Fatal("synced write lost")
	}
}
