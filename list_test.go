package pail

import (
	"context"
	"slices"
	"testing"
)

func TestListPaginationDelimiterAndEarlyBreak(t *testing.T) {
	f := newFakeS3()
	c := newTestClient(t, f, Options{})
	ctx := context.Background()
	if err := c.CreateBucket(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	b := c.Bucket("b")

	keys := []string{
		"a/1.txt",
		"a/2.txt",
		"b space+plus.txt",
		"c/sub/1.txt",
		"c/sub/2.txt",
		"d.txt",
	}
	for _, k := range keys {
		if _, err := b.PutBytes(ctx, k, []byte(k), nil); err != nil {
			t.Fatal(err)
		}
	}

	// Full paginated list with PageSize=2.
	var got []string
	for entry, err := range b.List(ctx, &ListOptions{PageSize: 2}) {
		if err != nil {
			t.Fatal(err)
		}
		if entry.IsPrefix {
			t.Fatalf("unexpected prefix entry: %+v", entry)
		}
		got = append(got, entry.Key)
	}
	if !slices.Equal(got, keys) {
		t.Fatalf("List = %v, want %v", got, keys)
	}
	if f.listPagesServed.Load() < 3 {
		t.Fatalf("expected >= 3 pages, got %d", f.listPagesServed.Load())
	}

	// Delimiter merges objects and prefixes in lexical order.
	var dirEntries []string
	for entry, err := range b.List(ctx, &ListOptions{Delimiter: "/"}) {
		if err != nil {
			t.Fatal(err)
		}
		if entry.IsPrefix {
			dirEntries = append(dirEntries, "DIR:"+entry.Key)
		} else {
			dirEntries = append(dirEntries, "OBJ:"+entry.Key)
		}
	}
	wantDir := []string{"DIR:a/", "OBJ:b space+plus.txt", "DIR:c/", "OBJ:d.txt"}
	if !slices.Equal(dirEntries, wantDir) {
		t.Fatalf("delimiter list = %v, want %v", dirEntries, wantDir)
	}

	// Early break stops pagination immediately without fetching extra pages.
	f.listPagesServed.Store(0)
	var firstTwo []string
	for entry, err := range b.List(ctx, &ListOptions{PageSize: 2}) {
		if err != nil {
			t.Fatal(err)
		}
		firstTwo = append(firstTwo, entry.Key)
		if len(firstTwo) == 2 {
			break
		}
	}
	if len(firstTwo) != 2 || f.listPagesServed.Load() != 1 {
		t.Fatalf("early break: got %v after %d pages", firstTwo, f.listPagesServed.Load())
	}

	// StartAfter + Limit.
	var sliceKeys []string
	for entry, err := range b.List(ctx, &ListOptions{StartAfter: "a/2.txt", Limit: 2}) {
		if err != nil {
			t.Fatal(err)
		}
		sliceKeys = append(sliceKeys, entry.Key)
	}
	wantSlice := []string{"b space+plus.txt", "c/sub/1.txt"}
	if !slices.Equal(sliceKeys, wantSlice) {
		t.Fatalf("StartAfter+Limit = %v, want %v", sliceKeys, wantSlice)
	}
}
