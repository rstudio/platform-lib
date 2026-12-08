package rscache

// Copyright (C) 2022 by RStudio, PBC

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rscache/test"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/types"
)

var errDup = errors.New("dup")

func fileCfg(q Queue, dup DuplicateMatcher, server rsstorage.StorageServer, recurser OptionalRecurser, timeout time.Duration) FileCacheConfig {
	return FileCacheConfig{
		Queue:            q,
		DuplicateMatcher: dup,
		StorageServer:    server,
		Recurser:         recurser,
		Timeout:          timeout,
	}
}

type fakeDupMatcher struct{}

func (f *fakeDupMatcher) IsDuplicate(err error) bool {
	return errors.Is(err, errDup)
}

type addParams struct {
	Item    QueueWork
	Address string
}

type fakeQueue struct {
	AddParams []addParams
	PushError error
	PollErrs  chan error
	// Notified when the first AddressedPush is received
	Received chan bool
	Lock     sync.Mutex
}

func (q *fakeQueue) AddressedPush(ctx context.Context, priority uint64, groupId int64, address string, work QueueWork) error {
	q.AddParams = append(q.AddParams, addParams{work, address})
	q.Lock.Lock()
	defer q.Lock.Unlock()
	if q.Received != nil {
		q.Received <- true
		q.Received = nil
	}
	return q.PushError
}

func (q *fakeQueue) PollAddress(ctx context.Context, address string) (errs <-chan error) {
	return q.PollErrs
}

type fakeRecurser struct{}

func (a *fakeRecurser) OptionallyRecurse(ctx context.Context, run func()) {
	run()
}

type FileCacheSuite struct {
	suite.Suite

	tempdirhelper test.TempDirHelper
}

func TestFileCacheSuite(t *testing.T) {
	suite.Run(t, &FileCacheSuite{})
}

func (s *FileCacheSuite) SetupSuite() {
	s.Require().Nil(s.tempdirhelper.SetUp())
}

func (s *FileCacheSuite) TearDownSuite() {
	s.Require().Nil(s.tempdirhelper.TearDown())
}

type worker struct {
	recursed bool
}

func (w *worker) recurse(run func()) {
	run()
	w.recursed = true
}

func (s *FileCacheSuite) TestNew() {
	q := &fakeQueue{}
	server := &rsstorage.DummyStorageServer{}
	r := &fakeRecurser{}
	dup := &fakeDupMatcher{}
	st := NewFileCache(fileCfg(q, dup, server, r, time.Second*30))
	s.Equal(&fileCache{
		queue:            q,
		duplicateMatcher: dup,
		server:           server,
		recurser:         r,
		timeout:          time.Second * 30,
		retry:            time.Millisecond * 200,
	}, st)
}

func (s *FileCacheSuite) TestCheckMissing() {
	server := &rsstorage.DummyStorageServer{
		GetOk: false,
	}
	st := NewFileCache(fileCfg(nil, nil, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}
	ok, err := st.Check(context.Background(), spec)
	s.Require().NoError(err)
	s.Require().False(ok)
}

func (s *FileCacheSuite) TestCheckAlreadyCached() {
	f, err := os.Create(filepath.Join(s.tempdirhelper.Dir(), "test"))
	s.Require().NoError(err)
	now := time.Now()
	server := &rsstorage.DummyStorageServer{
		GetOk:      true,
		GetSize:    64,
		GetModTime: now,
		GetReader:  f,
	}
	st := NewFileCache(fileCfg(nil, nil, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}
	ok, err := st.Check(context.Background(), spec)
	s.Require().NoError(err)
	s.Require().True(ok)
}

func (s *FileCacheSuite) TestCheckAlreadyCachedChunked() {
	f, err := os.Create(filepath.Join(s.tempdirhelper.Dir(), "test"))
	s.Require().NoError(err)
	now := time.Now()
	server := &rsstorage.DummyStorageServer{
		GetOk:      true,
		GetSize:    64,
		GetModTime: now,
		GetReader:  f,
		GetChunked: &types.ChunksInfo{
			Complete: true,
		},
	}
	st := NewFileCache(fileCfg(nil, nil, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}
	ok, err := st.Check(context.Background(), spec)
	s.Require().NoError(err)
	s.Require().True(ok)
}

func (s *FileCacheSuite) TestCheckAlreadyCachedChunkedButIncomplete() {
	f, err := os.Create(filepath.Join(s.tempdirhelper.Dir(), "test"))
	s.Require().NoError(err)
	now := time.Now()
	server := &rsstorage.DummyStorageServer{
		GetOk:      true,
		GetSize:    64,
		GetModTime: now,
		GetReader:  f,
		GetChunked: &types.ChunksInfo{
			Complete: false,
		},
	}
	st := NewFileCache(fileCfg(nil, nil, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}
	ok, err := st.Check(context.Background(), spec)
	s.Require().NoError(err)
	s.Require().False(ok)
}

func (s *FileCacheSuite) TestHeadAlreadyCached() {
	f, err := os.Create(filepath.Join(s.tempdirhelper.Dir(), "test"))
	s.Require().NoError(err)
	q := &fakeQueue{
		// Ensure we don't push
		PushError: errors.New("push error"),
	}
	now := time.Now()
	server := &rsstorage.DummyStorageServer{
		GetOk:      true,
		GetSize:    64,
		GetModTime: now,
		GetReader:  f,
	}
	dup := &fakeDupMatcher{}
	st := NewFileCache(fileCfg(q, dup, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}
	sz, ts, err := st.Head(context.Background(), spec)
	s.Require().NoError(err)
	// Nothing should have gone to the queue
	s.Require().Len(q.AddParams, 0)
	s.Require().Equal(int64(64), sz)
	s.Require().Equal(now.Unix(), ts.Unix())
}

func (s *FileCacheSuite) TestHeadAlreadyCachedChunked() {
	f, err := os.Create(filepath.Join(s.tempdirhelper.Dir(), "test"))
	s.Require().NoError(err)
	q := &fakeQueue{
		// Ensure we don't push
		PushError: errors.New("push error"),
	}
	now := time.Now()
	server := &rsstorage.DummyStorageServer{
		GetOk:      true,
		GetSize:    64,
		GetModTime: now,
		GetReader:  f,
		GetChunked: &types.ChunksInfo{
			Complete: true,
		},
	}
	dup := &fakeDupMatcher{}
	st := NewFileCache(fileCfg(q, dup, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}
	sz, ts, err := st.Head(context.Background(), spec)
	s.Require().NoError(err)
	// Nothing should have gone to the queue
	s.Require().Len(q.AddParams, 0)
	s.Require().Equal(int64(64), sz)
	s.Require().Equal(now.Unix(), ts.Unix())
}

func (s *FileCacheSuite) TestHeadAlreadyCachedChunkedButIncomplete() {
	f, err := os.Create(filepath.Join(s.tempdirhelper.Dir(), "test"))
	s.Require().NoError(err)
	q := &fakeQueue{
		// This will be thrown since we push the work to the queue when a
		// chunked asset is incomplete.
		PushError: errors.New("push error"),
	}
	now := time.Now()
	server := &rsstorage.DummyStorageServer{
		GetOk:      true,
		GetSize:    64,
		GetModTime: now,
		GetReader:  f,
		GetChunked: &types.ChunksInfo{
			Complete: false,
		},
	}
	dup := &fakeDupMatcher{}
	st := NewFileCache(fileCfg(q, dup, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}
	_, _, err = st.Head(context.Background(), spec)
	s.Require().EqualError(err, "push error")
}

func (s *FileCacheSuite) TestHeadResolvePushError() {
	q := &fakeQueue{
		PushError: errors.New("push error"),
	}
	server := &rsstorage.DummyStorageServer{}
	dup := &fakeDupMatcher{}
	st := NewFileCache(fileCfg(q, dup, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}
	_, _, err := st.Head(context.Background(), spec)
	s.Require().EqualError(err, "push error")
}

func (s *FileCacheSuite) TestHeadResolvePollError() {
	errCh := make(chan error)
	q := &fakeQueue{
		PollErrs: errCh,
	}
	go func() {
		errCh <- errors.New("poll error")
	}()

	server := &rsstorage.DummyStorageServer{}
	dup := &fakeDupMatcher{}
	st := NewFileCache(fileCfg(q, dup, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}
	_, _, err := st.Head(context.Background(), spec)
	s.Require().EqualError(err, "poll error")
}

func (s *FileCacheSuite) TestHeadResolveStillMissing() {
	errCh := make(chan error)
	q := &fakeQueue{
		PollErrs: errCh,
	}
	f, err := os.Create(filepath.Join(s.tempdirhelper.Dir(), "test"))
	s.Require().NoError(err)
	server := &rsstorage.DummyStorageServer{
		GetReader: f,
	}
	st := &fileCache{
		queue:            q,
		server:           server,
		timeout:          time.Millisecond * 100,
		retry:            time.Millisecond * 10,
		recurser:         &fakeRecurser{},
		duplicateMatcher: &fakeDupMatcher{},
	}
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}

	testDone := make(chan struct{})
	go func() {
		_, _, err := st.Head(context.Background(), spec)
		s.Require().EqualError(err, "error: FileCache reported address 'two' complete, but item was not found in cache")
		close(testDone)
	}()

	go func() {
		time.Sleep(time.Millisecond * 100)
		close(errCh)
	}()

	<-testDone

	// We should have timed out eventually, but after several attempts
	s.True(server.GetAttempts > 5)
}

func (s *FileCacheSuite) TestHeadResolveSuccess() {
	defer leaktest.Check(s.T())()

	errCh := make(chan error)

	q := &fakeQueue{
		PollErrs: errCh,
	}
	now := time.Now()
	server := &rsstorage.DummyStorageServer{
		GetSize:    6,
		GetModTime: now,
	}
	dup := &fakeDupMatcher{}
	st := NewFileCache(fileCfg(q, dup, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}

	testDone := make(chan struct{})
	go func() {
		sz, ts, err := st.Head(context.Background(), spec)
		s.Require().NoError(err)
		s.Require().Equal(int64(6), sz)
		s.Require().Equal(now.Unix(), ts.Unix())
		close(testDone)
	}()

	go func() {
		time.Sleep(time.Millisecond * 100)
		server.GetCheckLock.Lock()
		server.GetOk = true
		server.GetCheckLock.Unlock()
		close(errCh)
	}()

	<-testDone
}

func (s *FileCacheSuite) TestHeadResolveOkDuplicateResolver() {
	defer leaktest.Check(s.T())()

	errCh := make(chan error)
	q := &fakeQueue{
		PushError: errDup,
		PollErrs:  errCh,
	}
	now := time.Now()
	server := &rsstorage.DummyStorageServer{
		GetSize:    6,
		GetModTime: now,
	}
	dup := &fakeDupMatcher{}
	st := NewFileCache(fileCfg(q, dup, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}

	testDone := make(chan struct{})
	go func() {
		sz, ts, err := st.Head(context.Background(), spec)
		s.Require().NoError(err)
		s.Require().Equal(int64(6), sz)
		s.Require().Equal(now.Unix(), ts.Unix())
		close(testDone)
	}()

	go func() {
		time.Sleep(time.Millisecond * 100)
		server.GetCheckLock.Lock()
		server.GetOk = true
		server.GetCheckLock.Unlock()
		close(errCh)
	}()

	<-testDone
}

func (s *FileCacheSuite) TestHeadResolveContextCancelled() {
	defer leaktest.Check(s.T())()

	errCh := make(chan error)
	q := &fakeQueue{
		PollErrs: errCh,
	}
	server := &rsstorage.DummyStorageServer{}
	dup := &fakeDupMatcher{}
	st := NewFileCache(fileCfg(q, dup, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, _, err := st.Head(ctx, spec)
	s.Require().EqualError(err, "context canceled")
}

func (s *FileCacheSuite) TestGetAlreadyCached() {
	f, err := os.Create(filepath.Join(s.tempdirhelper.Dir(), "test"))
	s.Require().NoError(err)
	q := &fakeQueue{
		// Ensure we don't push
		PushError: errors.New("push error"),
	}
	server := &rsstorage.DummyStorageServer{
		GetOk:     true,
		GetReader: f,
	}
	dup := &fakeDupMatcher{}
	st := NewFileCache(fileCfg(q, dup, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}
	reader, err := st.Get(context.Background(), spec).AsReader()
	s.Require().NoError(err)
	// Nothing should have gone to the queue
	s.Require().Len(q.AddParams, 0)
	defer reader.Close()
	s.Same(f, reader)
}

func (s *FileCacheSuite) TestGetAlreadyCachedChunked() {
	defer leaktest.Check(s.T())()

	f, err := os.Create(filepath.Join(s.tempdirhelper.Dir(), "test"))
	s.Require().NoError(err)
	q := &fakeQueue{
		// Ensure we don't push
		PushError: errors.New("push error"),
	}
	now := time.Now()
	server := &rsstorage.DummyStorageServer{
		GetOk:      true,
		GetSize:    64,
		GetModTime: now,
		GetReader:  f,
		GetChunked: &types.ChunksInfo{
			Complete: true,
		},
	}
	dup := &fakeDupMatcher{}
	st := NewFileCache(fileCfg(q, dup, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}
	reader, err := st.Get(context.Background(), spec).AsReader()
	s.Require().NoError(err)
	// Nothing should have gone to the queue
	s.Require().Len(q.AddParams, 0)
	defer reader.Close()
	s.Same(f, reader)
}

func (s *FileCacheSuite) TestGetAlreadyCachedChunkedButIncomplete() {
	f, err := os.Create(filepath.Join(s.tempdirhelper.Dir(), "test"))
	s.Require().NoError(err)
	q := &fakeQueue{
		// This will be thrown since we push the work to the queue when a
		// chunked asset is incomplete.
		PushError: errors.New("push error"),
	}
	now := time.Now()
	server := &rsstorage.DummyStorageServer{
		GetOk:      true,
		GetSize:    64,
		GetModTime: now,
		GetReader:  f,
		GetChunked: &types.ChunksInfo{
			Complete: false,
		},
	}
	dup := &fakeDupMatcher{}
	st := NewFileCache(fileCfg(q, dup, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}
	_, err = st.Get(context.Background(), spec).AsReader()
	s.Require().EqualError(err, "push error")
}

func (s *FileCacheSuite) TestGetResolvePushError() {
	q := &fakeQueue{
		PushError: errors.New("push error"),
	}
	server := &rsstorage.DummyStorageServer{}
	dup := &fakeDupMatcher{}
	st := NewFileCache(fileCfg(q, dup, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}
	_, err := st.Get(context.Background(), spec).AsReader()
	s.Require().EqualError(err, "push error")
}

func (s *FileCacheSuite) TestGetResolvePollError() {
	errCh := make(chan error)
	q := &fakeQueue{
		PollErrs: errCh,
	}
	go func() {
		errCh <- errors.New("poll error")
	}()

	server := &rsstorage.DummyStorageServer{}
	dup := &fakeDupMatcher{}
	st := NewFileCache(fileCfg(q, dup, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}
	_, err := st.Get(context.Background(), spec).AsReader()
	s.Require().EqualError(err, "poll error")
}

func (s *FileCacheSuite) TestGetResolveStillMissing() {
	errCh := make(chan error)
	q := &fakeQueue{
		PollErrs: errCh,
	}
	f, err := os.Create(filepath.Join(s.tempdirhelper.Dir(), "test"))
	s.Require().NoError(err)
	server := &rsstorage.DummyStorageServer{
		GetReader: f,
	}
	st := &fileCache{
		queue:            q,
		server:           server,
		timeout:          time.Millisecond * 100,
		retry:            time.Millisecond * 10,
		recurser:         &fakeRecurser{},
		duplicateMatcher: &fakeDupMatcher{},
	}
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}

	testDone := make(chan struct{})
	go func() {
		_, err := st.Get(context.Background(), spec).AsReader()
		s.Require().EqualError(err, "error: FileCache reported address 'two' complete, but item was not found in cache")
		close(testDone)
	}()

	go func() {
		time.Sleep(time.Millisecond * 100)
		close(errCh)
	}()

	<-testDone

	// We should have timed out eventually, but after several attempts
	s.True(server.GetAttempts > 5)
}

func (s *FileCacheSuite) TestGetResolveSuccess() {
	f, err := os.Create(filepath.Join(s.tempdirhelper.Dir(), "test"))
	s.Require().NoError(err)

	errCh := make(chan error)

	q := &fakeQueue{
		PollErrs: errCh,
	}
	server := &rsstorage.DummyStorageServer{
		GetReader: f,
	}
	dup := &fakeDupMatcher{}
	st := NewFileCache(fileCfg(q, dup, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}

	testDone := make(chan struct{})
	go func() {
		reader, err := st.Get(context.Background(), spec).AsReader()
		s.Require().NoError(err)
		defer reader.Close()
		s.Require().Same(f, reader)
		close(testDone)
	}()

	go func() {
		time.Sleep(time.Millisecond * 100)
		server.GetCheckLock.Lock()
		server.GetOk = true
		server.GetCheckLock.Unlock()
		close(errCh)
	}()

	<-testDone
}

func (s *FileCacheSuite) TestGetResolveOkDuplicateResolver() {
	errCh := make(chan error)
	q := &fakeQueue{
		PushError: errDup,
		PollErrs:  errCh,
	}
	f, err := os.Create(filepath.Join(s.tempdirhelper.Dir(), "test"))
	s.Require().NoError(err)
	server := &rsstorage.DummyStorageServer{
		GetReader: f,
	}
	dup := &fakeDupMatcher{}
	st := NewFileCache(fileCfg(q, dup, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}

	testDone := make(chan struct{})
	go func() {
		reader, err := st.Get(context.Background(), spec).AsReader()
		s.Require().NoError(err)
		defer reader.Close()
		s.Require().Same(f, reader)
		close(testDone)
	}()

	go func() {
		time.Sleep(time.Millisecond * 100)
		server.GetCheckLock.Lock()
		server.GetOk = true
		server.GetCheckLock.Unlock()
		close(errCh)
	}()

	<-testDone
}

func (s *FileCacheSuite) TestGetResolveContextCancelled() {
	defer leaktest.Check(s.T())()

	errCh := make(chan error)
	q := &fakeQueue{
		PollErrs: errCh,
	}
	server := &rsstorage.DummyStorageServer{}
	dup := &fakeDupMatcher{}
	st := NewFileCache(fileCfg(q, dup, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := st.Get(ctx, spec).AsReader()
	s.Require().EqualError(err, "context canceled")
}

func (s *FileCacheSuite) TestUncacheError() {
	q := &fakeQueue{}
	server := &rsstorage.DummyStorageServer{
		RemoveErr: errors.New("remove error"),
	}
	dup := &fakeDupMatcher{}
	st := NewFileCache(fileCfg(q, dup, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}

	err := st.Uncache(context.Background(), spec)
	s.EqualError(err, "remove error")
}

func (s *FileCacheSuite) TestUncacheOk() {
	q := &fakeQueue{}
	server := &rsstorage.DummyStorageServer{}
	dup := &fakeDupMatcher{}
	st := NewFileCache(fileCfg(q, dup, server, &fakeRecurser{}, time.Second*30))
	spec := ResolverSpec{
		Work: &FakeWork{
			address: "two",
		},
	}

	err := st.Uncache(context.Background(), spec)
	s.Require().NoError(err)
}

type fakeGet struct {
	result bool
	notify chan bool
	lock   sync.Mutex
}

func (f *fakeGet) get() bool {
	f.lock.Lock()
	defer f.lock.Unlock()
	result := f.result
	if f.notify != nil {
		f.notify <- true
	}
	return result
}

func (s *FileCacheSuite) TestRetryingGetInitialSuccess() {
	st := &fileCache{
		recurser:         &fakeRecurser{},
		duplicateMatcher: &fakeDupMatcher{},
	}
	fakeGet := &fakeGet{result: true}
	result := st.retryingGet(context.Background(), "", "", fakeGet.get)
	s.True(result)
}

func (s *FileCacheSuite) TestRetryingGetTimeout() {

	st := &fileCache{
		timeout:          10 * time.Millisecond,
		retry:            50 * time.Millisecond,
		server:           &rsstorage.DummyStorageServer{},
		recurser:         &fakeRecurser{},
		duplicateMatcher: &fakeDupMatcher{},
	}
	fakeGet := &fakeGet{result: false}
	result := st.retryingGet(context.Background(), "", "", fakeGet.get)
	s.False(result)
}

func (s *FileCacheSuite) TestRetryingGetRetryOk() {
	defer leaktest.Check(s.T())()

	server := &rsstorage.DummyStorageServer{}
	st := &fileCache{
		timeout:          500 * time.Millisecond,
		retry:            1 * time.Millisecond,
		server:           server,
		recurser:         &fakeRecurser{},
		duplicateMatcher: &fakeDupMatcher{},
	}
	notify := make(chan bool)
	fakeGet := &fakeGet{
		result: false,
		notify: notify,
	}
	go func() {
		// Wait for 2 notifications (first try)
		<-notify
		<-notify
		// Wait for 2 notifications (second try)
		<-notify
		<-notify
		fakeGet.lock.Lock()
		fakeGet.result = true
		fakeGet.lock.Unlock()
		<-notify
		return
	}()
	result := st.retryingGet(context.Background(), "", "", fakeGet.get)
	s.True(result)

	// We should have flushed the NFS cache exactly twice
	s.Equal(2, server.Flushed)
}
