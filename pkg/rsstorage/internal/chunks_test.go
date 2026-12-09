package internal

// Copyright (C) 2026 by Posit Software, PBC

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsstorage"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/types"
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

// failingChunkServer writes info.json and the first chunk. It fails the Put
// of the second chunk, and then closes failed. The other StorageServer
// methods are not used, so they panic.
type failingChunkServer struct {
	rsstorage.StorageServer
	failed chan struct{}
}

func (f *failingChunkServer) Put(ctx context.Context, resolve types.Resolver, dir, address string) (string, string, error) {
	if address == "00000002" {
		close(f.failed)
		return "", "", errors.New("chunk put failed")
	}
	_, _, err := resolve(io.Discard)
	return dir, address, err
}

func (f *failingChunkServer) Remove(ctx context.Context, dir, address string) error {
	return nil
}

// slowNotifier counts the chunk notifications. On the first notification,
// it waits until the second chunk failed, and then a short time more. In this
// time, the chunk writer sends its error and closes its channels.
type slowNotifier struct {
	failed chan struct{}
	count  atomic.Int32
}

func (n *slowNotifier) Notify(ctx context.Context, c *types.ChunkNotification) error {
	if n.count.Add(1) == 1 {
		<-n.failed
		time.Sleep(10 * time.Millisecond)
	}
	return nil
}

// When the chunk writer fails, it closes its results channel. WriteChunked
// must not read the closed channel as a written chunk. If it does, it sends a
// notification for a chunk that does not exist, and it can return a byte
// count error instead of the error of the writer.
func (s *ChunksSuite) TestWriteChunkedFailedChunkSendsNoExtraNotification() {
	// The select in WriteChunked picks a ready case at random. Do the write
	// many times, so that the test finds the fault almost every time.
	for i := 0; i < 20; i++ {
		failed := make(chan struct{})
		notifier := &slowNotifier{failed: failed}
		w := &DefaultChunkUtils{
			ChunkSize: 1,
			Server:    &failingChunkServer{failed: failed},
			Notifier:  notifier,
		}
		// The resolver ignores the write error that it gets when the chunk
		// writer closes the pipe. Thus the only error comes from the chunk
		// writer.
		resolve := func(w io.Writer) (string, string, error) {
			_, _ = w.Write([]byte("abc"))
			return "", "", nil
		}

		err := w.WriteChunked(context.Background(), "dir", "address", 3, resolve)
		s.Require().EqualError(err, "chunk put failed")
		// Only the first chunk was written.
		s.Require().Equal(int32(1), notifier.count.Load())
	}
}
