package rscache

// Copyright (C) 2022 by RStudio, PBC

import (
	"bytes"
	"encoding/gob"
	"flag"
	"io"
	"io/ioutil"
	"testing"
	"time"

	"github.com/dgraph-io/ristretto/v2"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rscache/test"
)

type MemoryCacheSuite struct {
	suite.Suite
}

func TestMemoryCacheSuite(t *testing.T) {
	suite.Run(t, &MemoryCacheSuite{})
}

func (s *MemoryCacheSuite) TestNew() {
	dur := time.Hour * 2
	rc, err := ristretto.NewCache(&ristretto.Config[string, any]{
		NumCounters: 100,
		MaxCost:     1000,
		BufferItems: 64,
	})
	s.Require().NoError(err)
	m := NewMemoryCache(MemoryCacheConfig{TTL: dur, Ristretto: rc})
	s.Equal(&memoryCache{
		ttl:       time.Hour * 2,
		ristretto: rc,
	}, m)
}

type testItem struct {
	Name string
}

// After a `Set` to a ristretto cache, a few milliseconds may elapse before the item is
// available via a `Get`. This test helper attempts a `Get` every 5ms with a 300ms timeout
func pollingGet(address string, obj interface{}, m MemoryCache) (value *CacheReturn) {
	tick := time.NewTicker(time.Millisecond * 5)
	defer tick.Stop()
	timeout := time.NewTimer(time.Millisecond * 300)
	defer timeout.Stop()
	for {
		select {
		case <-tick.C:
			// this is a valid CacheReturn struct, even if it's empty. IsNull() means it wasn't found.
			value = m.Get(address)
			if !value.IsNull() || value.Error() != nil {
				return
			}
		case <-timeout.C:
			return &CacheReturn{}
		}
	}
}

func (s *MemoryCacheSuite) TestCacheStream() {
	dur := time.Hour
	rc, err := ristretto.NewCache(&ristretto.Config[string, any]{
		NumCounters: 100,
		MaxCost:     1000,
		BufferItems: 64,
	})
	s.Require().NoError(err)
	m := NewMemoryCache(MemoryCacheConfig{TTL: dur, Ristretto: rc})
	reader := ioutil.NopCloser(bytes.NewBuffer([]byte(`bob`)))
	input := &CacheReturn{Value: reader, Size: 3}
	err = m.Put("one", input)
	s.Require().NoError(err)
	testBuf := make([]byte, 10)
	// We replace the reader when we "Put" it, such that a subsequent read should work without a separate "Get" right away
	//    If you try to read from 'reader' it will be depleted
	reader, err = input.AsReader()
	s.Require().NoError(err)
	count, err := reader.Read(testBuf)
	s.Require().NoError(err)
	s.Equal(3, count)

	// sleep to allow the cache to have the value
	time.Sleep(100 * time.Millisecond)

	storedStream, err := m.Get("one").AsReader()
	s.Require().NoError(err)
	count, err = storedStream.Read(testBuf)
	s.Require().NoError(err)
	s.Equal(3, count)

	cacheValue := m.Get("three")
	s.Nil(cacheValue.Error())
	s.True(cacheValue.IsNull())

	m.Uncache("one")
	cacheValue = m.Get("one")
	s.Nil(cacheValue.Error())
	s.True(cacheValue.IsNull())
}

func (s *MemoryCacheSuite) TestCacheObject() {
	dur := time.Hour
	rc, err := ristretto.NewCache(&ristretto.Config[string, any]{
		NumCounters: 100,
		MaxCost:     1000,
		BufferItems: 64,
	})
	s.Require().NoError(err)
	m := NewMemoryCache(MemoryCacheConfig{TTL: dur, Ristretto: rc})

	gob.Register(testItem{})

	err = m.Put("one", &CacheReturn{Value: &testItem{"one"}})
	s.Require().NoError(err)

	cacheValue := pollingGet("one", &testItem{}, m)
	s.Nil(cacheValue.Error())
	s.False(cacheValue.IsNull())
	value, err := cacheValue.AsObject()
	s.Equal(&testItem{"one"}, value.(*testItem))

	cacheValue = pollingGet("three", &testItem{}, m)
	s.Nil(cacheValue.Error())
	s.True(cacheValue.IsNull())

	m.Uncache("one")
	cacheValue = pollingGet("one", &testItem{}, m)
	s.Nil(cacheValue.Error())
	s.True(cacheValue.IsNull())
}

// A special suite that uses a memory cache + object cache to verify that
// we correctly cache items in memory when requested and also verifies that
// limits are honored
type MemoryCacheIntegrationSuite struct {
	suite.Suite

	tempdirhelper test.TempDirHelper
}

var UpdateGolden = flag.Bool("update", false, "update .golden files")

func TestMemoryCacheIntegrationSuite(t *testing.T) {
	suite.Run(t, &MemoryCacheIntegrationSuite{})
}

func (s *MemoryCacheIntegrationSuite) SetupSuite() {
	s.Require().Nil(s.tempdirhelper.SetUp())
}

func (s *MemoryCacheIntegrationSuite) TearDownSuite() {
	s.Require().Nil(s.tempdirhelper.TearDown())
}

type unregisteredItem struct {
	Name string
}

func (s *MemoryCacheSuite) TestPutUnencodableObjectNotStored() {
	rc, err := ristretto.NewCache(&ristretto.Config[string, any]{
		NumCounters: 100,
		MaxCost:     1000,
		BufferItems: 64,
	})
	s.Require().NoError(err)
	m := NewMemoryCache(MemoryCacheConfig{TTL: time.Hour, Ristretto: rc})

	// The type is not registered with gob, so its size cannot be measured.
	err = m.Put("unencodable", &CacheReturn{Value: &unregisteredItem{Name: "a"}})
	s.Require().Error(err)
	s.Require().Regexp("^could not measure size of value for address unencodable: .*$", err.Error())

	// The item must not be stored.
	rc.Wait()
	s.True(m.Get("unencodable").IsNull())
}

// closeTrackingReader records whether Close was called.
type closeTrackingReader struct {
	io.Reader
	closed bool
}

func (r *closeTrackingReader) Close() error {
	r.closed = true
	return nil
}

func (s *MemoryCacheSuite) TestPutClosesReader() {
	rc, err := ristretto.NewCache(&ristretto.Config[string, any]{
		NumCounters: 100,
		MaxCost:     1000,
		BufferItems: 64,
	})
	s.Require().NoError(err)
	m := NewMemoryCache(MemoryCacheConfig{TTL: time.Hour, Ristretto: rc})

	reader := &closeTrackingReader{Reader: bytes.NewBufferString("bob")}
	input := &CacheReturn{Value: reader, Size: 3}
	err = m.Put("one", input)
	s.Require().NoError(err)

	// Put copies the data into memory, so it must close the reader it drained.
	s.True(reader.closed)
	s.Equal([]byte("bob"), input.Value)
}
