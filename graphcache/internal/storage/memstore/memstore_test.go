package memstore

import (
	"testing"

	"graphcache/internal/model"
)

func TestObjectRoundtrip(t *testing.T) {
	s := New()
	obj := model.Object{ID: 42, Type: model.TypeUser, Data: map[string]string{"name": "ada"}, CreatedAt: 1, UpdatedAt: 1}
	if err := s.ObjectPut(obj); err != nil {
		t.Fatal(err)
	}
	got, ok, err := s.ObjectGet(42)
	if err != nil || !ok {
		t.Fatalf("get: ok=%v err=%v", ok, err)
	}
	if got.Data["name"] != "ada" || got.Type != model.TypeUser {
		t.Fatalf("got %+v", got)
	}
	if err := s.ObjectDelete(42); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := s.ObjectGet(42); ok {
		t.Fatal("object should be gone")
	}
}

func TestAssocRangeNewestFirst(t *testing.T) {
	s := New()
	for i := 1; i <= 5; i++ {
		a := model.Assoc{ID1: 1, Type: model.AssocFriend, ID2: model.ObjectID(i), Time: int64(i * 10)}
		if err := s.AssocPut(a); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.AssocRange(1, model.AssocFriend, 0, 3)
	if err != nil {
		t.Fatal(err)
	}
	want := []model.ObjectID{5, 4, 3}
	if len(got) != 3 {
		t.Fatalf("len=%d", len(got))
	}
	for i, w := range want {
		if got[i].ID2 != w {
			t.Fatalf("pos %d: got %d want %d", i, got[i].ID2, w)
		}
	}
	// offset skips newest
	got, _ = s.AssocRange(1, model.AssocFriend, 2, 10)
	if len(got) != 3 || got[0].ID2 != 3 {
		t.Fatalf("offset read wrong: %+v", got)
	}
}

func TestAssocOutOfOrderInsert(t *testing.T) {
	s := New()
	times := []int64{50, 10, 30, 20, 40}
	for i, tm := range times {
		_ = s.AssocPut(model.Assoc{ID1: 7, Type: model.AssocLike, ID2: model.ObjectID(i + 100), Time: tm})
	}
	got, _ := s.AssocRange(7, model.AssocLike, 0, 10)
	for i := 1; i < len(got); i++ {
		if got[i-1].Time < got[i].Time {
			t.Fatalf("not sorted desc: %v then %v", got[i-1].Time, got[i].Time)
		}
	}
}

func TestAssocReplaceKeepsCount(t *testing.T) {
	s := New()
	_ = s.AssocPut(model.Assoc{ID1: 1, Type: model.AssocFriend, ID2: 2, Time: 10})
	_ = s.AssocPut(model.Assoc{ID1: 1, Type: model.AssocFriend, ID2: 2, Time: 99}) // re-friend, newer time
	n, _ := s.AssocCount(1, model.AssocFriend)
	if n != 1 {
		t.Fatalf("count=%d want 1", n)
	}
	got, _ := s.AssocRange(1, model.AssocFriend, 0, 1)
	if got[0].Time != 99 {
		t.Fatalf("replace did not update time: %d", got[0].Time)
	}
}

func TestAssocTimeRange(t *testing.T) {
	s := New()
	for i := 1; i <= 10; i++ {
		_ = s.AssocPut(model.Assoc{ID1: 3, Type: model.AssocComment, ID2: model.ObjectID(i), Time: int64(i)})
	}
	got, err := s.AssocTimeRange(3, model.AssocComment, 4, 7, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 4 || got[0].Time != 7 || got[3].Time != 4 {
		t.Fatalf("time range wrong: %+v", got)
	}
	got, _ = s.AssocTimeRange(3, model.AssocComment, 4, 7, 2)
	if len(got) != 2 || got[0].Time != 7 {
		t.Fatalf("limited time range wrong: %+v", got)
	}
}

func TestAssocDelete(t *testing.T) {
	s := New()
	_ = s.AssocPut(model.Assoc{ID1: 1, Type: model.AssocFriend, ID2: 2, Time: 1})
	ok, err := s.AssocDelete(1, model.AssocFriend, 2)
	if err != nil || !ok {
		t.Fatalf("delete: %v %v", ok, err)
	}
	ok, _ = s.AssocDelete(1, model.AssocFriend, 2)
	if ok {
		t.Fatal("double delete reported existed")
	}
	n, _ := s.AssocCount(1, model.AssocFriend)
	if n != 0 {
		t.Fatalf("count=%d", n)
	}
}

func TestMaxObjectID(t *testing.T) {
	s := New()
	for _, id := range []model.ObjectID{5, 199, 23} {
		_ = s.ObjectPut(model.Object{ID: id, Type: model.TypeUser})
	}
	got, _ := s.MaxObjectID()
	if got != 199 {
		t.Fatalf("max=%d", got)
	}
}
