package rscache

// Copyright (C) 2022 by RStudio, PBC

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/gob"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rscache"
	"github.com/rstudio/platform-lib/v4/pkg/rscache/test"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/servers/file"
)

type MemoryBackedFileCacheSuite struct {
	suite.Suite

	tempdirhelper test.TempDirHelper
}

func TestMemoryBackedFileCacheSuite(t *testing.T) {
	suite.Run(t, &MemoryBackedFileCacheSuite{})
}

func fileCfg(q rscache.Queue, dup rscache.DuplicateMatcher, server rsstorage.StorageServer, recurser rscache.OptionalRecurser, timeout time.Duration) rscache.FileCacheConfig {
	return rscache.FileCacheConfig{
		Queue:            q,
		DuplicateMatcher: dup,
		StorageServer:    server,
		Recurser:         recurser,
		Timeout:          timeout,
	}
}

type FakeWork struct {
	address string
	dir     string
}

func (*FakeWork) Type() uint64 {
	return 0
}

func (f *FakeWork) Address() string {
	return f.address
}

func (f *FakeWork) Dir() string {
	return f.dir
}

type FakeReadCloser struct {
	io.Reader
}

func (*FakeReadCloser) Close() error {
	return nil
}

var errDup = errors.New("dup")

type fakeDupMatcher struct{}

func (f *fakeDupMatcher) IsDuplicate(err error) bool {
	return err == errDup
}

type addParams struct {
	Item    rscache.QueueWork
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

func (q *fakeQueue) AddressedPush(ctx context.Context, priority uint64, groupId int64, address string, work rscache.QueueWork) error {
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

func (s *MemoryBackedFileCacheSuite) SetupSuite() {
	s.Require().Nil(s.tempdirhelper.SetUp())
}

func (s *MemoryBackedFileCacheSuite) TearDownSuite() {
	s.Require().Nil(s.tempdirhelper.TearDown())
}

func memCfg(fc rscache.FileCache, mc rscache.MemoryCache, maxMemoryPerObject int64) rscache.MemoryBackedFileCacheConfig {
	return rscache.MemoryBackedFileCacheConfig{
		FileCache:          fc,
		MemoryCache:        mc,
		MaxMemoryPerObject: maxMemoryPerObject,
	}
}

func (s *MemoryBackedFileCacheSuite) TestGetNotInMemoryPutsInMemory() {
	defer leaktest.Check(s.T())()

	ctx := context.Background()

	// In memory cache doesn't have the item we need
	m := rscache.NewFakeMemoryCache(true)

	// Add an item to the cache on disk
	fPath := filepath.Join(s.tempdirhelper.Dir(), "two")
	f, err := os.Create(fPath)
	_, err = f.WriteString("two")
	s.Require().NoError(err)
	f.Close()

	errs := make(chan error)
	fakeQueue := &fakeQueue{
		PollErrs: errs,
	}
	dup := &fakeDupMatcher{}
	server := file.NewStorageServer(file.StorageServerArgs{
		Dir:          s.tempdirhelper.Dir(),
		ChunkSize:    4096,
		Class:        "test",
		CacheTimeout: time.Minute,
		WalkTimeout:  time.Minute,
	})
	fc := rscache.NewFileCache(fileCfg(fakeQueue, dup, server, &fakeRecurser{}, time.Second*30))
	st := rscache.NewMemoryBackedFileCache(memCfg(fc, m, 10000000))

	close(errs)

	spec := rscache.ResolverSpec{
		CacheInMemory: true,
		Work: &FakeWork{
			address: "two",
		},
	}
	buf := new(bytes.Buffer)

	// First pass loads the content from the FileStorageServer and loads it into RAM.
	obj, err := st.Get(ctx, spec).AsReader()
	s.Require().NoError(err)
	buf.ReadFrom(obj)
	s.Equal("two", buf.String())

	// Now cached in memory
	obj, err = st.Get(ctx, spec).AsReader()
	s.NoError(err)
	buf.Reset()
	buf.ReadFrom(obj)
	s.Equal("two", buf.String())

	// Change item cached on disk
	fPath = filepath.Join(s.tempdirhelper.Dir(), "two")
	f, err = os.Create(fPath)
	s.Require().NoError(err)
	_, err = f.WriteString("two-updated")
	s.Require().NoError(err)
	f.Close()

	// sleep a bit to allow the new data to enter the cache. It shouldn't reload the file if the memory cache hasn't
	//expired, so here no change should happen.
	pollingGet("doesnt-matter", make([]byte, 0), m)

	// Ensure we get the old item from memory via object cache. The new file will get picked up only after the memory
	//     cache expires.
	obj, err = st.Get(ctx, spec).AsReader()
	s.NoError(err)
	buf.Reset()
	buf.ReadFrom(obj)
	s.Equal("two", buf.String())
}

func (s *MemoryBackedFileCacheSuite) TestGetNotInMemory() {
	defer leaktest.Check(s.T())()

	// In memory cache doesn't have the item we need
	m := rscache.NewFakeMemoryCache(true)
	err := m.Put("one", &rscache.CacheReturn{Value: &testItem{"one"}})

	fPath := filepath.Join(s.tempdirhelper.Dir(), "TestGetNotInMemory")
	f, err := os.Create(fPath)
	s.Require().NoError(err)

	enc := gob.NewEncoder(f)
	err = enc.Encode(&testItem{"TestGetNotInMemory"})
	s.Require().NoError(err)

	errs := make(chan error)
	fakeQueue := &fakeQueue{
		PollErrs: errs,
	}
	dup := &fakeDupMatcher{}
	server := file.NewStorageServer(file.StorageServerArgs{
		Dir:          s.tempdirhelper.Dir(),
		ChunkSize:    4096,
		Class:        "test",
		CacheTimeout: time.Minute,
		WalkTimeout:  time.Minute,
	})
	fc := rscache.NewFileCache(fileCfg(fakeQueue, dup, server, &fakeRecurser{}, time.Second*30))
	st := rscache.NewMemoryBackedFileCache(memCfg(fc, m, 10000000))

	close(errs)

	spec := rscache.ResolverSpec{
		CacheInMemory: false,
		Work: &FakeWork{
			address: "TestGetNotInMemory",
		},
	}
	cacheValue := st.GetObject(context.Background(), spec, &testItem{})
	s.Require().Nil(cacheValue.Error())
	s.Equal(&testItem{"TestGetNotInMemory"}, cacheValue.Value)
	s.Equal("file", cacheValue.ReturnedFrom)

	// Still not in memory
	cacheValue = st.GetObject(context.Background(), spec, &testItem{})
	s.Require().Nil(cacheValue.Error())
	s.Equal("file", cacheValue.ReturnedFrom)
}

func (s *MemoryBackedFileCacheSuite) TestGetNotInMemoryGzipped() {
	defer leaktest.Check(s.T())()

	fPath := filepath.Join(s.tempdirhelper.Dir(), "TestGetNotInMemoryGzipped")
	f, err := os.Create(fPath)
	s.Require().NoError(err)

	gzw := gzip.NewWriter(f)
	enc := gob.NewEncoder(gzw)
	err = enc.Encode(&testItem{"TestGetNotInMemoryGzipped"})
	s.Require().NoError(err)
	err = gzw.Flush()
	s.Require().NoError(err)
	gzw.Close()
	f.Close()

	errs := make(chan error)
	fakeQueue := &fakeQueue{
		PollErrs: errs,
	}
	dup := &fakeDupMatcher{}
	server := file.NewStorageServer(file.StorageServerArgs{
		Dir:          s.tempdirhelper.Dir(),
		ChunkSize:    4096,
		Class:        "test",
		CacheTimeout: time.Minute,
		WalkTimeout:  time.Minute,
	})
	m := rscache.NewFakeMemoryCache(true)
	err = m.Put("one", &rscache.CacheReturn{Value: &testItem{"one"}})
	fc := rscache.NewFileCache(fileCfg(fakeQueue, dup, server, &fakeRecurser{}, time.Second*30))
	st := rscache.NewMemoryBackedFileCache(memCfg(fc, m, 10000000))

	close(errs)

	spec := rscache.ResolverSpec{
		CacheInMemory: false,
		Work: &FakeWork{
			address: "TestGetNotInMemoryGzipped",
		},
		Gzip: true,
	}
	cacheValue := st.GetObject(context.Background(), spec, &testItem{})
	obj, err := cacheValue.AsObject()
	s.Require().NoError(err)
	s.Equal(&testItem{"TestGetNotInMemoryGzipped"}, obj)
	s.Equal("file", cacheValue.ReturnedFrom)
}

func (s *MemoryBackedFileCacheSuite) TestObjectGetNotInMemoryPutsInMemory() {
	defer leaktest.Check(s.T())()

	// In memory cache doesn't have the item we need
	m := rscache.NewFakeMemoryCache(true)
	err := m.Put("one", &rscache.CacheReturn{Value: &testItem{"one"}})

	// We create a file with our cached contents. This is then loaded into the memory cache when first requested.
	//    This mimics our general workflow, where a "runner" of some sort will create the result on the file store,
	//    and that will then be read in to give the result on the service side.
	fPath := filepath.Join(s.tempdirhelper.Dir(), "putsInMemoryTest")
	f, err := os.Create(fPath)
	s.Require().NoError(err)

	enc := gob.NewEncoder(f)
	err = enc.Encode(&testItem{"putsInMemoryTest"})
	s.Require().NoError(err)

	errs := make(chan error)
	fakeQueue := &fakeQueue{
		PollErrs: errs,
	}
	dup := &fakeDupMatcher{}
	server := file.NewStorageServer(file.StorageServerArgs{
		Dir:          s.tempdirhelper.Dir(),
		ChunkSize:    4096,
		Class:        "test",
		CacheTimeout: time.Minute,
		WalkTimeout:  time.Minute,
	})
	fc := rscache.NewFileCache(fileCfg(fakeQueue, dup, server, &fakeRecurser{}, time.Second*30))
	st := rscache.NewMemoryBackedFileCache(memCfg(fc, m, 10000000))

	close(errs)

	spec := rscache.ResolverSpec{
		CacheInMemory: true,
		Work: &FakeWork{
			address: "putsInMemoryTest",
		},
	}
	// The first "get" call should put it into memory
	cacheValue := st.GetObject(context.Background(), spec, &testItem{})
	s.Require().Nil(cacheValue.Error())
	obj, err := cacheValue.AsObject()
	s.Equal(&testItem{"putsInMemoryTest"}, obj)
	s.Equal("file", cacheValue.ReturnedFrom)

	// Second get should have it in memory. It will be stored as a decoded object in memory
	//    TODO: it would be nice to mock the gob decode functionality somehow to ensure that it is not called.
	cacheValue = st.GetObject(context.Background(), spec, &testItem{})
	s.Require().Nil(cacheValue.Error())
	obj, err = cacheValue.AsObject()
	s.Equal(&testItem{"putsInMemoryTest"}, obj.(*testItem))
	s.Equal("memory", cacheValue.ReturnedFrom)
}

func (s *MemoryBackedFileCacheSuite) TestGetObjectTooLargeForMemory() {
	defer leaktest.Check(s.T())()

	ctx := context.Background()

	// In memory cache doesn't have the item we need
	m := rscache.NewFakeMemoryCache(true)

	// Add an item to the cache on disk
	fPath := filepath.Join(s.tempdirhelper.Dir(), "two")
	f, err := os.Create(fPath)
	_, err = f.WriteString("two")
	s.Require().NoError(err)
	f.Close()

	errs := make(chan error)
	fakeQueue := &fakeQueue{
		PollErrs: errs,
	}
	dup := &fakeDupMatcher{}
	server := file.NewStorageServer(file.StorageServerArgs{
		Dir:          s.tempdirhelper.Dir(),
		ChunkSize:    4096,
		Class:        "test",
		CacheTimeout: time.Minute,
		WalkTimeout:  time.Minute,
	})
	fc := rscache.NewFileCache(fileCfg(fakeQueue, dup, server, &fakeRecurser{}, time.Second*30))
	st := rscache.NewMemoryBackedFileCache(memCfg(fc, m, 1))

	close(errs)

	spec := rscache.ResolverSpec{
		CacheInMemory: true,
		Work: &FakeWork{
			address: "two",
		},
	}
	buf := new(bytes.Buffer)

	// First pass loads the content from the FileStorageServer
	obj, err := st.Get(ctx, spec).AsReader()
	s.Require().NoError(err)
	buf.ReadFrom(obj)
	s.Equal("two", buf.String())

	// Not cached in memory because the file is larger than our allowed memory threshold
	cacheValue := st.Get(ctx, spec)
	s.Nil(cacheValue.Error())
	s.Equal("file", cacheValue.ReturnedFrom)

	// Change item cached on disk
	fPath = filepath.Join(s.tempdirhelper.Dir(), "two")
	f, err = os.Create(fPath)
	s.Require().NoError(err)
	_, err = f.WriteString("two-updated")
	s.Require().NoError(err)
	f.Close()

	// Ensure we get the current item on disk. Since it is too large for memory, we should always get the on-disk value
	obj, err = st.Get(ctx, spec).AsReader()
	s.NoError(err)
	buf.Reset()
	buf.ReadFrom(obj)
	s.Equal("two-updated", buf.String())
}

func (s *MemoryBackedFileCacheSuite) TestGetObjectStoringInMemoryFailsDoesNotError() {
	defer leaktest.Check(s.T())()

	// In memory cache doesn't have the item we need
	m := rscache.NewFakeMemoryCache(true)
	m.PutErr = errors.New("oh no")

	// We create a file with our cached contents. This is then loaded into the memory cache when first requested.
	//    This mimics our general workflow, where a "runner" of some sort will create the result on the file store,
	//    and that will then be read in to give the result on the service side.
	fPath := filepath.Join(s.tempdirhelper.Dir(), "putsInMemoryTest")
	f, err := os.Create(fPath)
	s.Require().NoError(err)

	enc := gob.NewEncoder(f)
	err = enc.Encode(&testItem{"putsInMemoryTest"})
	s.Require().NoError(err)

	errs := make(chan error)
	fakeQueue := &fakeQueue{
		PollErrs: errs,
	}
	server := file.NewStorageServer(file.StorageServerArgs{
		Dir:          s.tempdirhelper.Dir(),
		ChunkSize:    4096,
		Class:        "test",
		CacheTimeout: time.Minute,
		WalkTimeout:  time.Minute,
	})
	dup := &fakeDupMatcher{}
	fc := rscache.NewFileCache(fileCfg(fakeQueue, dup, server, &fakeRecurser{}, time.Second*30))
	st := rscache.NewMemoryBackedFileCache(memCfg(fc, m, 10000000))

	close(errs)

	spec := rscache.ResolverSpec{
		CacheInMemory: true,
		Work: &FakeWork{
			address: "putsInMemoryTest",
		},
	}

	val, err := st.GetObject(context.Background(), spec, &testItem{}).AsObject()
	s.Require().NoError(err)
	s.Require().Equal(&testItem{"putsInMemoryTest"}, val)
}

func (s *MemoryBackedFileCacheSuite) TestGetStoringInMemoryFailsDoesNotError() {
	defer leaktest.Check(s.T())()

	// In memory cache doesn't have the item we need
	m := rscache.NewFakeMemoryCache(true)
	m.PutErr = errors.New("oh no")

	errs := make(chan error)
	fakeQueue := &fakeQueue{
		PollErrs: errs,
	}
	dup := &fakeDupMatcher{}
	server := file.NewStorageServer(file.StorageServerArgs{
		Dir:          s.tempdirhelper.Dir(),
		ChunkSize:    4096,
		Class:        "test",
		CacheTimeout: time.Minute,
		WalkTimeout:  time.Minute,
	})
	fc := rscache.NewFileCache(fileCfg(fakeQueue, dup, server, &fakeRecurser{}, time.Second*30))
	st := rscache.NewMemoryBackedFileCache(memCfg(fc, m, 10000000))

	close(errs)

	fPath := filepath.Join(s.tempdirhelper.Dir(), "TestGetNotInMemory")
	f, err := os.Create(fPath)
	s.Require().NoError(err)
	_, err = f.WriteString("TestGetNotInMemory")
	s.Require().NoError(err)
	f.Close()

	spec := rscache.ResolverSpec{
		CacheInMemory: true,
		Work: &FakeWork{
			address: "TestGetNotInMemory",
		},
	}

	cacheValue := st.Get(context.Background(), spec)
	s.Require().Nil(cacheValue.Error())
	s.Equal("file", cacheValue.ReturnedFrom)

	obj, err := cacheValue.AsReader()

	buf := new(bytes.Buffer)
	buf.ReadFrom(obj)
	s.Equal("TestGetNotInMemory", buf.String())

	buf.Reset()

	// Still not in memory
	cacheValue = st.Get(context.Background(), spec)
	s.Require().Nil(cacheValue.Error())
	s.Equal("file", cacheValue.ReturnedFrom)

	obj, err = cacheValue.AsReader()

	buf.ReadFrom(obj)
	s.Equal("TestGetNotInMemory", buf.String())
}
