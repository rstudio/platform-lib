package rsstorage

// Copyright (C) 2026 by Posit Software, PBC

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type PrefixSuite struct {
	suite.Suite
}

func TestPrefixSuite(t *testing.T) {
	suite.Run(t, &PrefixSuite{})
}

func (s *PrefixSuite) TestItemKey() {
	s.Equal("GIT_1_2_3.gob", ItemKey("", "GIT_1_2_3.gob"))
	s.Equal("upsi/abc", ItemKey("upsi", "abc"))
	s.Equal("a/b/c", ItemKey("a/b", "c"))
}

func (s *PrefixSuite) TestKeyHasPrefix() {
	s.True(KeyHasPrefix("", "GIT_1_2_3.gob", "GIT_"))
	s.True(KeyHasPrefix("", "GIT_1_2_3.gob", ""))
	s.False(KeyHasPrefix("", "27_GIT_1_2_3.gob", "GIT_"))
	s.False(KeyHasPrefix("upsi", "abc", "GIT_"))
	// A prefix need not fall on a path boundary.
	s.True(KeyHasPrefix("a", "bc", "a/b"))
	s.False(KeyHasPrefix("a", "c", "a/b"))
}

// TestSubtreeMayMatch is the pruning contract for a tree walk. Getting this
// wrong in the false direction silently drops results, which is worse than the
// full walk it replaces, so the boundary cases are enumerated explicitly.
func (s *PrefixSuite) TestSubtreeMayMatch() {
	// The root and the empty prefix always qualify.
	s.True(SubtreeMayMatch("", "GIT_"))
	s.True(SubtreeMayMatch("anything", ""))

	// The prefix descends into this directory, so a match may lie deeper.
	s.True(SubtreeMayMatch("a", "a/b/c"))
	s.True(SubtreeMayMatch("a/b", "a/b/c"))

	// The directory is itself inside the prefix, so everything below matches.
	s.True(SubtreeMayMatch("GIT_x", "GIT_"))
	s.True(SubtreeMayMatch("a", "a"))

	// Unrelated subtrees are pruned. This is the case that makes a root-level
	// prefix cheap: none of the cache's real subdirectories can match.
	s.False(SubtreeMayMatch("upsi", "GIT_"))
	s.False(SubtreeMayMatch("temp", "GIT_"))

	// A sibling that merely shares a name prefix with the first path segment
	// must NOT be descended: keys under "ab" are "ab/...", which can never begin
	// with "a/b". Comparing against dir+"/" is what separates this from the
	// "a/bc" case below.
	s.False(SubtreeMayMatch("ab", "a/b"))

	// But a directory whose own name extends the prefix's last segment DOES
	// qualify: keys under "a/bc" are "a/bc/...", which do begin with "a/b".
	s.True(SubtreeMayMatch("a/bc", "a/b"))
}
