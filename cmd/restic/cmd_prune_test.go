package main

import (
	"context"
	"testing"

	"github.com/restic/restic/internal/restic"
	rtest "github.com/restic/restic/internal/test"
)

// treeHandle returns a distinct tree-blob handle for the given seed.
func treeHandle(seed byte) restic.BlobHandle {
	var id restic.ID
	id[0] = seed
	return restic.BlobHandle{ID: id, Type: restic.TreeBlob}
}

// dataHandle returns a distinct data-blob handle for the given seed.
func dataHandle(seed byte) restic.BlobHandle {
	var id restic.ID
	id[0] = seed
	return restic.BlobHandle{ID: id, Type: restic.DataBlob}
}

// buildTreeGroups assigns `count` distinct tree blobs to each listed group id.
// The seed keeps handles unique across groups.
func buildTreeGroups(perGroup map[uint32]int) map[restic.BlobHandle]uint32 {
	tg := make(map[restic.BlobHandle]uint32)
	seed := byte(0)
	for g, n := range perGroup {
		for i := 0; i < n; i++ {
			tg[treeHandle(seed)] = g
			seed++
		}
	}
	return tg
}

func TestDemoteSmallGroups(t *testing.T) {
	// four groups with 1/3/2/3 tree blobs; keep the two largest. Ranking is by
	// count, tie broken by ascending id, so groups 2 and 4 (both count 3) win
	// and are remapped to the dense range 1..2; groups 1 and 3 are dropped so
	// their blobs fall back to the shared bucket.
	tg := buildTreeGroups(map[uint32]int{1: 1, 2: 3, 3: 2, 4: 3})
	demoteSmallGroups(tg, nil, 2)

	counts := make(map[uint32]int)
	for _, g := range tg {
		counts[g]++
	}

	// only the dense ids 1 and 2 must survive, with the original counts (3 each)
	rtest.Equals(t, map[uint32]int{1: 3, 2: 3}, counts)
}

func TestDemoteSmallGroupsNoOp(t *testing.T) {
	// budget >= number of groups: nothing is dropped, but ids are still
	// remapped to a dense 1..K range (here already dense, so unchanged counts).
	tg := buildTreeGroups(map[uint32]int{1: 2, 2: 1, 3: 4})
	demoteSmallGroups(tg, nil, 3)

	counts := make(map[uint32]int)
	for _, g := range tg {
		counts[g]++
	}
	rtest.Equals(t, map[uint32]int{1: 4, 2: 2, 3: 1}, counts)
}

func TestDemoteSmallGroupsKeepsSharedTrees(t *testing.T) {
	// the shared-tree bucket is the largest group, but it is neither ranked nor
	// demoted, so the budget of one goes to group 2
	tg := buildTreeGroups(map[uint32]int{1: 1, 2: 2, sharedTreeGroup: 5})
	demoteSmallGroups(tg, nil, 1)

	counts := make(map[uint32]int)
	for _, g := range tg {
		counts[g]++
	}
	rtest.Equals(t, map[uint32]int{1: 2, sharedTreeGroup: 5}, counts)
}

func TestDemoteSmallGroupsPrefersLocalized(t *testing.T) {
	countGroups := func(tg map[restic.BlobHandle]uint32) map[uint32]int {
		counts := make(map[uint32]int)
		for _, g := range tg {
			counts[g]++
		}
		return counts
	}

	// group 1 is larger, but all tree blobs of group 2 are already stored in
	// pack files of their own, so group 2 is kept (weight 6 against 4)
	tg := buildTreeGroups(map[uint32]int{1: 4, 2: 3})
	demoteSmallGroups(tg, map[uint32]int{2: 3}, 1)
	rtest.Equals(t, map[uint32]int{1: 3}, countGroups(tg))

	// a group more than twice as large is kept instead (weight 7 against 6)
	tg = buildTreeGroups(map[uint32]int{1: 7, 2: 3})
	demoteSmallGroups(tg, map[uint32]int{2: 3}, 1)
	rtest.Equals(t, map[uint32]int{1: 7}, countGroups(tg))
}

// fakePackBlob is a minimal restic.PackBlob that only carries the pack and
// the blob handle.
type fakePackBlob struct {
	pack restic.ID
	h    restic.BlobHandle
}

func (b fakePackBlob) PackID() restic.ID                  { return b.pack }
func (b fakePackBlob) Handle() restic.BlobHandle          { return b.h }
func (b fakePackBlob) CiphertextLength() uint             { return 0 }
func (b fakePackBlob) UncompressedCiphertextLength() uint { return 0 }
func (b fakePackBlob) PlaintextLength() uint              { return 0 }
func (b fakePackBlob) IsCompressed() bool                 { return false }

// fakeBlobLister is a restic.ListBlobser over a fixed list of blobs.
type fakeBlobLister []fakePackBlob

func (l fakeBlobLister) ListBlobs(_ context.Context, fn func(restic.PackBlob)) error {
	for _, b := range l {
		fn(b)
	}
	return nil
}

func TestLocalizedTreeBlobs(t *testing.T) {
	packA, packB, packC := restic.ID{1}, restic.ID{2}, restic.ID{3}
	treeGroups := map[restic.BlobHandle]uint32{
		treeHandle(1): 1,
		treeHandle(2): 1,
		treeHandle(3): 2,
		treeHandle(4): 2,
		treeHandle(5): 1,
	}
	idx := fakeBlobLister{
		// group 1 only, the tree blob without a group is unused
		{pack: packA, h: treeHandle(1)},
		{pack: packA, h: treeHandle(2)},
		{pack: packA, h: treeHandle(9)},
		// group 2 only
		{pack: packB, h: treeHandle(3)},
		// groups 1 and 2 mixed
		{pack: packC, h: treeHandle(4)},
		{pack: packC, h: treeHandle(5)},
		// data blobs have no group
		{pack: restic.ID{4}, h: dataHandle(1)},
	}

	localized, err := localizedTreeBlobs(context.TODO(), idx, treeGroups)
	rtest.OK(t, err)
	rtest.Equals(t, map[uint32]int{1: 2, 2: 1}, localized)
}

// fakeBlobSet is a minimal restic.FindBlobSet backed by a map, used to verify
// that groupingSet forwards every insert to the underlying set.
type fakeBlobSet map[restic.BlobHandle]struct{}

func (s fakeBlobSet) Has(bh restic.BlobHandle) bool { _, ok := s[bh]; return ok }
func (s fakeBlobSet) Insert(bh restic.BlobHandle)   { s[bh] = struct{}{} }

func TestGroupingSet(t *testing.T) {
	inner := fakeBlobSet{}
	gs := &groupingSet{inner: inner, treeGroups: make(map[restic.BlobHandle]uint32)}

	tree := treeHandle(1)
	shared := treeHandle(2)
	data := dataHandle(3)

	// group 1 reaches both tree blobs and a data blob first
	gs.cur = 1
	gs.Insert(tree)
	gs.Insert(shared)
	gs.Insert(data)
	rtest.Assert(t, gs.Has(shared), "a tree of the current group must be reported as present")

	// for group 2 a tree of group 1 is absent, so that FindUsedBlobs walks it
	// again; reaching it moves it to the shared-tree bucket
	gs.cur = 2
	rtest.Assert(t, !gs.Has(shared), "a tree of another group must be reported as absent")
	gs.Insert(shared)
	rtest.Assert(t, gs.Has(shared), "a shared tree must be reported as present")

	// group 3 does not walk the shared tree again
	gs.cur = 3
	rtest.Assert(t, gs.Has(shared), "a shared tree must be reported as present to every group")
	gs.Insert(shared)

	// only tree blobs are recorded
	rtest.Equals(t, map[restic.BlobHandle]uint32{tree: 1, shared: sharedTreeGroup}, gs.treeGroups)

	// every handle, tree or data, is forwarded to the underlying set
	rtest.Assert(t, inner.Has(tree), "tree blob not forwarded to inner set")
	rtest.Assert(t, inner.Has(shared), "tree blob not forwarded to inner set")
	rtest.Assert(t, inner.Has(data), "data blob not forwarded to inner set")

	// data blobs and unknown blobs are answered by the underlying set
	rtest.Assert(t, gs.Has(data), "Has should report a forwarded data blob as present")
	rtest.Assert(t, !gs.Has(treeHandle(9)), "Has should report an unknown blob as absent")
}
