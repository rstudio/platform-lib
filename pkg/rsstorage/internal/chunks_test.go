package internal

// Copyright (C) 2026 by Posit Software, PBC

import (
	"context"
	"testing"

	"github.com/stretchr/testify/suite"
)

type ChunksSuite struct {
	suite.Suite
}

func TestChunksSuite(t *testing.T) {
	suite.Run(t, &ChunksSuite{})
}

func (s *ChunksSuite) TestWriteChunkedZeroChunkSize() {
	w := &DefaultChunkUtils{}
	err := w.WriteChunked(context.Background(), "dir", "address", 10, nil)
	s.Require().EqualError(err, "chunk size must be greater than zero")
}
