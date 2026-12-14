package main

import (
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
