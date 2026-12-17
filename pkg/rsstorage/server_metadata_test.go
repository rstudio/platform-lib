package rsstorage

// Copyright (C) 2022 by RStudio, PBC

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
)

type MetadataServerSuite struct {
	suite.Suite
}

func TestMetadataServerSuite(t *testing.T) {
	suite.Run(t, &MetadataServerSuite{})
}

type cacheStore struct {
	getErr error
	got    string
	useErr error
	used   string
}

type FakeFileIOFile struct {
	name     string
	close    error
	contents *bytes.Buffer
	stat     os.FileInfo
	statErr  error
}

func (f *FakeFileIOFile) Seek(offset int64, whence int) (int64, error) {
	return 0, nil
}

func (f *FakeFileIOFile) Stat() (os.FileInfo, error) {
	return f.stat, f.statErr
}

func (f *FakeFileIOFile) Name() string {
	return f.name
}

func (f *FakeFileIOFile) Close() error {
	return f.close
}

func (f *FakeFileIOFile) Read(p []byte) (n int, err error) {
	return f.contents.Read(p)
}

func (f *FakeFileIOFile) Write(p []byte) (n int, err error) {
	return 0, nil
}

func (s *cacheStore) CacheObjectEnsureExists(cacheName, key string) error {
	if s.getErr == nil {
		s.got = key
	}
	return s.getErr
}

func (s *cacheStore) CacheObjectMarkUse(cacheName, key string, accessTime time.Time) error {
	if s.useErr == nil {
		s.used = key
	}
	return s.useErr
}

func (s *MetadataServerSuite) TestNew() {
	parentServer := &DummyStorageServer{}
	cstore := &cacheStore{}
	server := NewMetadataStorageServer(MetadataStorageServerArgs{
		Name:   "test",
		Server: parentServer,
		Store:  cstore,
	})
	s.Equal(&MetadataStorageServer{
		StorageServer: parentServer,
		name:          "test",
		store:         cstore,
	}, server)
}

func (s *MetadataServerSuite) TestGetServerErr() {
	parentServer := &DummyStorageServer{
		GetErr: errors.New("get error"),
	}
	cstore := &cacheStore{}
	server := &MetadataStorageServer{
		StorageServer: parentServer,
		store:         cstore,
		name:          "test",
	}
	_, _, _, _, ok, err := server.Get(context.Background(), "testdir", "storageaddress")
	s.False(ok)
	s.EqualError(err, "get error")
}

func (s *MetadataServerSuite) TestGetStoreErr() {
	parentServer := &DummyStorageServer{
		GetOk: true,
	}
	cstore := &cacheStore{
		useErr: errors.New("store get error"),
	}
	server := &MetadataStorageServer{
		StorageServer: parentServer,
		store:         cstore,
		name:          "test",
	}
	_, _, _, _, ok, err := server.Get(context.Background(), "testdir", "storageaddress")
	s.False(ok)
	s.EqualError(err, "store get error")
}

func (s *MetadataServerSuite) TestGetOk() {
	f := &FakeFileIOFile{}
	parentServer := &DummyStorageServer{
		GetOk:     true,
		GetReader: f,
	}
	cstore := &cacheStore{}
	server := &MetadataStorageServer{
		StorageServer: parentServer,
		store:         cstore,
		name:          "test",
	}
	r, _, _, _, ok, err := server.Get(context.Background(), "somedir", "storageaddress")
	s.Equal(f, r)
	s.True(ok)
	s.NoError(err)
	s.Equal("somedir/storageaddress", cstore.used)
}

func (s *MetadataServerSuite) TestPutServerErr() {
	parentServer := &DummyStorageServer{
		PutErr: errors.New("put error"),
	}
	cstore := &cacheStore{}
	server := &MetadataStorageServer{
		StorageServer: parentServer,
		store:         cstore,
		name:          "test",
	}
	resolve := func(w io.Writer) (string, string, error) {
		return "", "", nil
	}
	_, _, err := server.Put(context.Background(), resolve, "adir", "storageaddress")
	s.EqualError(err, "put error")
}

func (s *MetadataServerSuite) TestPutStoreErr() {
	parentServer := &DummyStorageServer{}
	cstore := &cacheStore{
		getErr: errors.New("use error"),
	}
	server := &MetadataStorageServer{
		StorageServer: parentServer,
		store:         cstore,
		name:          "test",
	}
	resolve := func(w io.Writer) (string, string, error) {
		return "", "", nil
	}
	_, _, err := server.Put(context.Background(), resolve, "adir", "storageaddress")
	s.EqualError(err, "use error")
}

func (s *MetadataServerSuite) TestPutOk() {
	parentServer := &DummyStorageServer{}
	cstore := &cacheStore{}
	server := &MetadataStorageServer{
		StorageServer: parentServer,
		store:         cstore,
		name:          "test",
	}
	resolve := func(w io.Writer) (string, string, error) {
		return "adir", "storageaddress", nil
	}
	_, _, err := server.Put(context.Background(), resolve, "", "")
	s.NoError(err)
	s.Equal("adir/storageaddress", cstore.got)
}
