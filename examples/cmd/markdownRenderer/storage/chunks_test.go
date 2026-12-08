package storage

// Copyright (C) 2022 by RStudio, PBC

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/examples/cmd/markdownRenderer/notifytypes"
	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/broadcaster"
	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/listener"
	storagetypes "github.com/rstudio/platform-lib/v4/pkg/rsstorage/types"
)

type fakeBroadcaster struct {
	l chan listener.Notification
}

func (f *fakeBroadcaster) IP() string {
	return ""
}

func (f *fakeBroadcaster) Subscribe(dataType uint8) <-chan listener.Notification {
	return f.l
}

func (f *fakeBroadcaster) SubscribeOne(dataType uint8, matcher broadcaster.Matcher) <-chan listener.Notification {
	return f.l
}

func (f *fakeBroadcaster) Unsubscribe(ch <-chan listener.Notification) {
}

type dummyStore struct {
	notify error
}

func (d *dummyStore) Notify(ctx context.Context, channel string, n interface{}) error {
	return d.notify
}

type ChunksSuite struct {
	suite.Suite
}

func TestChunksSuite(t *testing.T) {
	suite.Run(t, &ChunksSuite{})
}

func (s *ChunksSuite) TestWait() {
	ctx := context.Background()
	awb := &fakeBroadcaster{
		l: make(chan listener.Notification),
	}
	w := NewExampleChunkWaiter(awb)
	s.Require().Equal(&ExampleChunkWaiter{awb: awb}, w)

	// Test waiting for chunk (ok)
	cn := &storagetypes.ChunkNotification{
		Timeout: time.Minute,
		Chunk:   3,
	}
	go func() {
		awb.l <- notifytypes.NewChunkNotification("", 4)
	}()
	w.WaitForChunk(ctx, cn)

	// Test waiting for chunk (timeout)
	cn = &storagetypes.ChunkNotification{
		Timeout: time.Millisecond,
		Chunk:   3,
	}
	w.WaitForChunk(ctx, cn)
}

func (s *ChunksSuite) TestNotify() {
	ctx := context.Background()
	cstore := &dummyStore{
		notify: errors.New("some error"),
	}
	cn := NewExampleChunkNotifier(cstore)
	s.Require().Equal(&ExampleChunkNotifier{store: cstore}, cn)

	err := cn.Notify(ctx, &storagetypes.ChunkNotification{})
	s.Require().EqualError(err, "some error")

	cstore.notify = nil
	err = cn.Notify(ctx, &storagetypes.ChunkNotification{})
	s.Require().NoError(err)
}

func (s *ChunksSuite) TestMatch() {
	cm := &ExampleChunkMatcher{}
	n := notifytypes.NewChunkNotification("myAddress", 10)
	s.Require().True(cm.Match(n, "myAddress"))
	s.Require().False(cm.Match(n, "notMyAddress"))
}
