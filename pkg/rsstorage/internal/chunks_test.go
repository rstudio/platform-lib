package internal

// Copyright (C) 2026 by Posit Software, PBC

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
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

// A resolver that copies from an upstream body returns its write error. When a
// chunk Put fails, WriteChunked must still return the Put error, not the closed
// pipe error the resolver saw.
func (s *ChunksSuite) TestWriteChunkedFailedChunkErrorReachesResolver() {
	for i := 0; i < 20; i++ {
		failed := make(chan struct{})
		w := &DefaultChunkUtils{
			ChunkSize: 1,
			Server:    &failingChunkServer{failed: failed},
			Notifier:  &slowNotifier{failed: failed},
		}
		resolve := func(w io.Writer) (string, string, error) {
			_, err := w.Write([]byte("abc"))
			return "", "", err
		}

		err := w.WriteChunked(context.Background(), "dir", "address", 3, resolve)
		s.Require().EqualError(err, "chunk put failed")
	}
}

// recordingChunkServer writes every Put through its resolver. It counts the
// Remove calls, and records a chunk Put that runs after the clean up Remove.
type recordingChunkServer struct {
	rsstorage.StorageServer
	mu             sync.Mutex
	removes        int
	putAfterRemove bool
	// putDone receives after each chunk Put.
	putDone chan struct{}
}

func (f *recordingChunkServer) Put(ctx context.Context, resolve types.Resolver, dir, address string) (string, string, error) {
	_, _, err := resolve(io.Discard)
	if address == "info.json" {
		return dir, address, err
	}
	f.mu.Lock()
	// The first Remove clears the directory before the write.
	if f.removes > 1 {
		f.putAfterRemove = true
	}
	f.mu.Unlock()
	if err == nil {
		select {
		case f.putDone <- struct{}{}:
		default:
		}
	}
	return dir, address, err
}

func (f *recordingChunkServer) Remove(ctx context.Context, dir, address string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.removes++
	return nil
}

type nopNotifier struct{}

func (nopNotifier) Notify(ctx context.Context, c *types.ChunkNotification) error { return nil }

// When the resolver fails, WriteChunked must stop the chunk writer before it
// returns. Otherwise the writer can block forever sending a result, or write a
// chunk after the clean up removed the directory.
func (s *ChunksSuite) TestWriteChunkedFailedResolverStopsWriter() {
	for i := 0; i < 20; i++ {
		func() {
			defer leaktest.Check(s.T())()
			server := &recordingChunkServer{putDone: make(chan struct{}, 1)}
			w := &DefaultChunkUtils{
				ChunkSize: 1,
				Server:    server,
				Notifier:  nopNotifier{},
			}
			// Write one chunk, wait until its Put is done, then fail. The
			// writer's result and the resolver error are then ready together.
			resolve := func(w io.Writer) (string, string, error) {
				if _, err := w.Write([]byte("a")); err != nil {
					return "", "", err
				}
				<-server.putDone
				return "", "", errors.New("resolve failed")
			}

			err := w.WriteChunked(context.Background(), "dir", "address", 5, resolve)
			s.Require().Error(err)

			server.mu.Lock()
			defer server.mu.Unlock()
			s.Require().Equal(2, server.removes)
			s.Require().False(server.putAfterRemove, "a chunk Put ran after the clean up")
		}()
	}
}
