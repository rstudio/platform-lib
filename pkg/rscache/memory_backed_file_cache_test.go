package rscache

// Copyright (C) 2022 by RStudio, PBC

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rscache/test"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage"
)

type MemoryBackedFileCacheSuite struct {
	suite.Suite

	tempdirhelper test.TempDirHelper
}

func TestMemoryBackedFileCacheSuite(t *testing.T) {
	suite.Run(t, &MemoryBackedFileCacheSuite{})
}

type FakeReadCloser struct {
	io.Reader
}

func (*FakeReadCloser) Close() error {
	return nil
}

// FakeFileCache implements the FileCache interface for testing
type FakeFileCache struct {
	GetResult *CacheReturn
}

func (f *FakeFileCache) Get(ctx context.Context, resolver ResolverSpec) *CacheReturn {
	return f.GetResult
}

func (f *FakeFileCache) Check(ctx context.Context, resolver ResolverSpec) (bool, error) {
	return false, nil
}

func (f *FakeFileCache) Head(ctx context.Context, resolver ResolverSpec) (int64, time.Time, error) {
	return 0, time.Time{}, nil
}

func (f *FakeFileCache) Uncache(ctx context.Context, resolver ResolverSpec) error {
	return nil
}

func (s *MemoryBackedFileCacheSuite) SetupSuite() {
	s.Require().Nil(s.tempdirhelper.SetUp())
}

func (s *MemoryBackedFileCacheSuite) TearDownSuite() {
	s.Require().Nil(s.tempdirhelper.TearDown())
}

func memCfg(fc FileCache, mc MemoryCache, maxMemoryPerObject int64) MemoryBackedFileCacheConfig {
	return MemoryBackedFileCacheConfig{
		FileCache:          fc,
		MemoryCache:        mc,
		MaxMemoryPerObject: maxMemoryPerObject,
	}
}

func (s *MemoryBackedFileCacheSuite) TestGetInMemory() {
	defer leaktest.Check(s.T())()

	m := NewFakeMemoryCache(true)
	st := &MemoryBackedFileCache{
		fc: nil,
		mc: m,
	}

	err := m.Put("one", &CacheReturn{Value: &testItem{"one"}})

	spec := ResolverSpec{
		CacheInMemory: true,
		Work: &FakeWork{
			address: "one",
		},
	}

	obj, err := st.GetObject(context.Background(), spec, &testItem{}).AsObject()
	s.Require().NoError(err)
	s.Equal(&testItem{"one"}, obj.(*testItem))
}

func (s *MemoryBackedFileCacheSuite) TestGetDoesNotCacheErrors() {
	defer leaktest.Check(s.T())()

	m := NewFakeMemoryCache(true)
	fc := &FakeFileCache{
		GetResult: &CacheReturn{
			Err:      errors.New("some cache error"),
			CacheKey: "error-key",
			Size:     10,
		},
	}
	st := NewMemoryBackedFileCache(memCfg(fc, m, 10000000))

	spec := ResolverSpec{
		CacheInMemory: true,
		Work: &FakeWork{
			address: "error-key",
		},
	}

	// Call Get which should return the error
	result := st.Get(context.Background(), spec)
	s.Require().EqualError(result.Err, "some cache error")

	// Verify the error result was NOT cached in memory
	cached := m.Get("error-key")
	s.True(cached.IsNull())
}

func (s *MemoryBackedFileCacheSuite) TestGetCachesSuccessfulResults() {
	defer leaktest.Check(s.T())()

	m := NewFakeMemoryCache(true)
	fc := &FakeFileCache{
		GetResult: &CacheReturn{
			Value:    []byte("success data"),
			CacheKey: "success-key",
			Size:     10,
			Complete: true,
		},
	}
	st := NewMemoryBackedFileCache(memCfg(fc, m, 10000000))

	spec := ResolverSpec{
		CacheInMemory: true,
		Work: &FakeWork{
			address: "success-key",
		},
	}

	// Call Get which should return successful result
	result := st.Get(context.Background(), spec)
	s.Require().NoError(result.Err)

	// Verify the successful result WAS cached in memory
	cached := m.Get("success-key")
	s.False(cached.IsNull())
	s.Equal("memory", cached.ReturnedFrom)
}

func (s *MemoryBackedFileCacheSuite) TestGetNotInMemoryErrs() {
	defer leaktest.Check(s.T())()

	// In memory cache doesn't have the item we need
	m := NewFakeMemoryCache(true)
	err := m.Put("one", &CacheReturn{Value: &testItem{"one"}})
	s.Require().NoError(err)
	err = m.Put("two", &CacheReturn{Err: errors.New("cache error")})
	s.Require().NoError(err)

	st := &DummyMemoryBackedFileCache{
		MC: m,
	}

	spec := ResolverSpec{
		CacheInMemory: false,
		Work: &FakeWork{
			address: "two",
		},
	}
	_, err = st.GetObject(context.Background(), spec, &testItem{}).AsObject()
	s.Require().EqualError(err, "cache error")
}

func (s *MemoryBackedFileCacheSuite) TestGetNotInMemoryErrsDecoding() {
	defer leaktest.Check(s.T())()

	b := &FakeReadCloser{Reader: bytes.NewBufferString("dummy")}

	// In memory cache doesn't have the item we need
	m := NewFakeMemoryCache(true)
	err := m.Put("one", &CacheReturn{Value: &testItem{"one"}})

	st := &DummyMemoryBackedFileCache{
		RcFunc: func(spec ResolverSpec) (io.ReadCloser, int64) { return b, 3 },
		MC:     m,
	}

	spec := ResolverSpec{
		CacheInMemory: false,
		Retries:       1,
		Work: &FakeWork{
			address: "two",
		},
	}
	_, err = st.GetObject(context.Background(), spec, &testItem{}).AsObject()
	s.Require().EqualError(err, "EOF")
}

func (s *MemoryBackedFileCacheSuite) TestGetNotInMemoryErrsDecodingRetryFails() {
	defer leaktest.Check(s.T())()

	r := func(spec ResolverSpec) (io.ReadCloser, int64) {
		b := bytes.NewBufferString("dummy")
		return &FakeReadCloser{Reader: b}, 5
	}

	// In memory cache doesn't have the item we need
	m := NewFakeMemoryCache(true)
	err := m.Put("one", &CacheReturn{Value: &testItem{"one"}})

	st := &DummyMemoryBackedFileCache{
		RcFunc: r,
		MC:     m,
	}

	spec := ResolverSpec{
		CacheInMemory: false,
		Retries:       0,
		Work: &FakeWork{
			address: "two",
		},
	}
	_, err = st.GetObject(context.Background(), spec, &testItem{}).AsObject()
	s.Require().EqualError(err, "unexpected EOF")
}

func (s *MemoryBackedFileCacheSuite) TestGetNotInMemoryErrsDecodingRetrySucceeds() {
	defer leaktest.Check(s.T())()

	var attempts int

	r := func(spec ResolverSpec) (io.ReadCloser, int64) {
		attempts++
		if spec.Retries == 0 {
			// pass bad data on the first attempt
			b := bytes.NewBufferString("dummy")
			return &FakeReadCloser{Reader: b}, 5
		} else {
			// pass good data on the second attempt
			bytes := bytes.NewBuffer([]byte{})
			enc := gob.NewEncoder(bytes)
			enc.Encode(&testItem{"one"})
			return &FakeReadCloser{Reader: bytes}, int64(len(bytes.String()))
		}
	}

	// In memory cache doesn't have the item we need
	m := NewFakeMemoryCache(true)
	err := m.Put("one", &CacheReturn{Value: &testItem{"one"}})

	st := &DummyMemoryBackedFileCache{
		RcFunc: r,
		MC:     m,
	}

	spec := ResolverSpec{
		CacheInMemory: false,
		Retries:       0,
		Work: &FakeWork{
			address: "two",
		},
	}
	obj, err := st.GetObject(context.Background(), spec, &testItem{}).AsObject()
	s.Require().NoError(err)
	s.Equal(2, attempts)
	s.Equal(&testItem{"one"}, obj.(*testItem))
}

func (s *MemoryBackedFileCacheSuite) TestCheckInMemory() {
	ctx := context.Background()
	defer leaktest.Check(s.T())()

	server := &rsstorage.DummyStorageServer{
		GetOk: false,
	}

	m := NewFakeMemoryCache(true)
	fc := NewFileCache(fileCfg(nil, nil, server, &fakeRecurser{}, time.Second*30))
	st := NewMemoryBackedFileCache(memCfg(fc, m, 10000000))

	spec := ResolverSpec{
		CacheInMemory: true,
		Work: &FakeWork{
			address: "one",
		},
	}

	ok, err := st.Check(ctx, spec)
	s.Require().NoError(err)
	s.False(ok)

	err = m.Put("one", &CacheReturn{Value: &testItem{"one"}, ReturnedFrom: "space"})
	s.Require().NoError(err)

	cacheValue := m.Get("one")
	obj, err := cacheValue.AsObject()
	s.Require().NoError(err)
	s.Equal(&testItem{"one"}, obj.(*testItem))
	s.Equal("memory", cacheValue.ReturnedFrom)

	ok, err = st.Check(ctx, spec)
	s.Require().NoError(err)
	s.True(ok)

	mbfcCacheValue := st.GetObject(context.Background(), spec, &testItem{})
	obj, err = mbfcCacheValue.AsObject()
	s.Require().NoError(err)
	s.Equal(&testItem{"one"}, obj.(*testItem))
	s.Equal("memory", mbfcCacheValue.ReturnedFrom)
}
