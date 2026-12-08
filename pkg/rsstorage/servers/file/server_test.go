package file

// Copyright (C) 2022 by RStudio, PBC

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/fortytw2/leaktest"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsstorage"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/internal"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/internal/servertest"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/types"
)

type FakeReadCloser struct {
	io.Reader
}

func (*FakeReadCloser) Close() error {
	return nil
}

type FileStorageServerSuite struct {
	suite.Suite

	tempDirHelper servertest.TempDirHelper
}

func (s *FileStorageServerSuite) SetupTest() {
	s.tempDirHelper = servertest.TempDirHelper{}
	s.Require().Nil(s.tempDirHelper.SetUp())
}

func (s *FileStorageServerSuite) TearDownTest() {
	s.Require().Nil(s.tempDirHelper.TearDown())
}

func TestFileStorageServerSuite(t *testing.T) {
	suite.Run(t, &FileStorageServerSuite{})
}

func (s *FileStorageServerSuite) TestNew() {
	wn := &servertest.DummyWaiterNotifier{
		Ch: make(chan bool, 1),
	}
	server := NewStorageServer(StorageServerArgs{
		Dir:          "test",
		ChunkSize:    4096,
		Waiter:       wn,
		Notifier:     wn,
		Class:        "classname",
		CacheTimeout: time.Minute,
		WalkTimeout:  time.Minute * 2,
	})

	ss := server.(*StorageServer)
	s.Equal("test", ss.dir)
	s.Equal("classname", ss.class)
	s.Equal(time.Minute, ss.cacheTimeout)
	s.Equal(time.Minute*2, ss.walkTimeout)

	chunker := ss.chunker.(*internal.DefaultChunkUtils)
	s.Equal(uint64(4096), chunker.ChunkSize)
	s.Same(ss, chunker.Server)
	s.Same(wn, chunker.Waiter)
	s.Same(wn, chunker.Notifier)
	s.Equal(rsstorage.DefaultChunkPollTimeout, chunker.PollTimeout)
	s.Equal(rsstorage.DefaultMaxChunkAttempts, chunker.MaxAttempts)

	s.Require().Equal("test", server.Dir())
	s.Require().Equal(rsstorage.StorageTypeFile, server.Type())
}

type fakeFileIO struct {
	open           fileIOFile
	openErr        error
	openStaging    fileIOFile
	openStagingErr error
	renamed        int
	stagingToPerm  error
	permanent      string
	removed        int
	remove         error
	removedAll     int
	removeAll      error
	flush          error
	mkdir          error
	stat           os.FileInfo
	statErr        error
}

func (f *fakeFileIO) Stat(name string) (os.FileInfo, error) {
	return f.stat, f.statErr
}

func (f *fakeFileIO) MkdirAll(name string, perm os.FileMode) error {
	return f.mkdir
}

func (f *fakeFileIO) Open(name string) (fileIOFile, error) {
	return f.open, f.openErr
}

func (f *fakeFileIO) OpenStaging(dir, prefix string) (fileIOFile, error) {
	return f.openStaging, f.openStagingErr
}

func (f *fakeFileIO) Move(stagedAt, permanent string) error {
	f.renamed++
	if f.stagingToPerm == nil {
		f.permanent = permanent
	}
	return f.stagingToPerm
}

func (f *fakeFileIO) Remove(location string) error {
	f.removed++
	return f.remove
}

func (f *fakeFileIO) RemoveAll(location string) error {
	f.removedAll++
	return f.removeAll
}

func (f *fakeFileIO) FlushWithChownAndStat(location string) error {
	return f.flush
}

type fakeFileStat struct {
	ts  time.Time
	sz  int64
	dir bool
}

func (f *fakeFileStat) Name() string {
	return "name"
}

func (f *fakeFileStat) Size() int64 {
	return f.sz
}

func (f *fakeFileStat) Mode() os.FileMode {
	return os.FileMode(0)
}

func (f *fakeFileStat) ModTime() time.Time {
	return f.ts
}

func (f *fakeFileStat) IsDir() bool {
	return f.dir
}

func (f *fakeFileStat) Sys() interface{} {
	return nil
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

type trackableFile struct {
	*FakeFileIOFile
	onClose func()
}

func (t *trackableFile) Close() error {
	if t.onClose != nil {
		t.onClose()
	}
	return t.FakeFileIOFile.Close()
}

func (s *FileStorageServerSuite) TestCheckOpenErr() {
	server := &StorageServer{
		fileIO: &fakeFileIO{
			statErr: errors.New("open error"),
		},
	}
	ok, _, _, _, err := server.Check(context.Background(), "", "storageaddress")
	s.False(ok)
	s.EqualError(err, "open error")
}

func (s *FileStorageServerSuite) TestCheckNotExist() {
	server := &StorageServer{
		fileIO: &fakeFileIO{
			statErr: os.ErrNotExist,
		},
	}
	ok, _, _, _, err := server.Check(context.Background(), "", "storageaddress")
	s.False(ok)
	s.NoError(err)
}

func (s *FileStorageServerSuite) TestCheckOk() {
	now := time.Now()
	stat := &fakeFileStat{
		ts: now,
		sz: 65,
	}
	server := &StorageServer{
		fileIO: &fakeFileIO{
			stat: stat,
		},
	}
	ok, chunked, sz, ts, err := server.Check(context.Background(), "", "storageaddress")
	s.True(ok)
	s.Require().Nil(chunked)
	s.Equal(int64(65), sz)
	s.Equal(now.Unix(), ts.Unix())
	s.NoError(err)
}

func (s *FileStorageServerSuite) TestCheckChunked() {
	ctx := context.Background()
	now := time.Now()
	nowbytes, err := now.MarshalJSON()
	s.Require().NoError(err)
	info := []byte(`{malformed:"}`)
	buf := bytes.NewBuffer(info)
	stat := &fakeFileStat{
		ts:  now,
		sz:  65,
		dir: true,
	}
	file := &FakeFileIOFile{
		name:     "info.json",
		contents: buf,
	}
	fio := &fakeFileIO{
		stat:    stat,
		open:    file,
		openErr: errors.New("info open error"),
	}
	server := &StorageServer{
		fileIO: fio,
	}

	ok, _, _, _, err := server.Check(ctx, "", "storageaddress")
	s.Require().False(ok)
	s.Require().Error(err)
	s.Require().Regexp("^no chunked directory 'info.json' for storageaddress: info open error$", err.Error())

	fio.openErr = nil
	ok, _, _, _, err = server.Check(ctx, "", "storageaddress")
	s.Require().False(ok)
	s.Require().Error(err)
	s.Require().Regexp("^error decoding chunked directory 'info.json' for storageaddress: .+$", err.Error())

	info = []byte(fmt.Sprintf(`{"chunk_size":64,"file_size":3232,"num_chunks":15,"complete":true,"mod_time":%s}`, string(nowbytes)))
	buf = bytes.NewBuffer(info)
	file.contents = buf
	ok, chunked, sz, ts, err := server.Check(ctx, "", "storageaddress")
	s.True(ok)
	s.NotNil(chunked)
	s.Equal(int64(3232), sz)
	s.Equal(now.Unix(), ts.Unix())
	s.NoError(err)
}

func (s *FileStorageServerSuite) TestGetOpenErr() {
	server := &StorageServer{
		fileIO: &fakeFileIO{
			openErr: errors.New("open error"),
		},
	}
	r, _, _, _, ok, err := server.Get(context.Background(), "", "storageaddress")
	s.Nil(r)
	s.False(ok)
	s.EqualError(err, "open error")
}

func (s *FileStorageServerSuite) TestGetNotExist() {
	server := &StorageServer{
		fileIO: &fakeFileIO{
			openErr: os.ErrNotExist,
		},
	}
	r, _, _, _, ok, err := server.Get(context.Background(), "", "storageaddress")
	s.Nil(r)
	s.False(ok)
	s.NoError(err)
}

func (s *FileStorageServerSuite) TestGetStatErrClosesFile() {
	closed := false
	f := &FakeFileIOFile{
		statErr: errors.New("stat error"),
	}
	server := &StorageServer{
		fileIO: &fakeFileIO{
			open: &trackableFile{
				FakeFileIOFile: f,
				onClose:        func() { closed = true },
			},
		},
	}
	r, _, _, _, ok, err := server.Get(context.Background(), "", "storageaddress")
	s.Nil(r)
	s.False(ok)
	s.EqualError(err, "stat error")
	s.True(closed)
}

func (s *FileStorageServerSuite) TestGetOk() {
	f := &FakeFileIOFile{
		stat: &fakeFileStat{},
	}
	server := &StorageServer{
		fileIO: &fakeFileIO{
			open: f,
		},
	}
	r, ch, _, _, ok, err := server.Get(context.Background(), "", "storageaddress")
	s.Equal(f, r)
	s.True(ok)
	s.Require().Nil(ch)
	s.NoError(err)
}

func (s *FileStorageServerSuite) TestGetChunked() {
	ctx := context.Background()
	f := &FakeFileIOFile{
		stat: &fakeFileStat{
			dir: true,
		},
	}
	b := bytes.NewBufferString("hello, I am some data")
	rc := &FakeReadCloser{
		Reader: b,
	}
	now := time.Now()
	chunker := &servertest.DummyChunkUtils{
		Read: rc,
		ReadCh: &types.ChunksInfo{
			Complete: true,
		},
		ReadSz:  int64(b.Len()),
		ReadMod: now,
		ReadErr: errors.New("chunked read error"),
	}
	server := &StorageServer{
		fileIO: &fakeFileIO{
			open: f,
		},
		chunker: chunker,
	}
	r, _, _, _, ok, err := server.Get(ctx, "", "storageaddress")
	s.EqualError(err, "error reading chunked directory files for storageaddress: chunked read error")
	s.False(ok)
	s.Nil(r)

	chunker.ReadErr = nil
	r, ch, sz, mod, ok, err := server.Get(ctx, "", "storageaddress")
	s.NoError(err)
	s.Equal(rc, r)
	s.True(ok)
	s.Equal(&types.ChunksInfo{
		ChunkSize: 0,
		FileSize:  0,
		ModTime:   time.Time{},
		NumChunks: 0,
		Complete:  true,
	}, ch)
	s.Equal(int64(b.Len()), sz)
	s.Equal(now, mod)
}

func (s *FileStorageServerSuite) TestFlushFails() {
	server := &StorageServer{
		fileIO: &fakeFileIO{
			flush: errors.New("flush error"),
		},
	}
	// Ensure no panic
	server.Flush(context.Background(), "", "storageaddress")
}

func (s *FileStorageServerSuite) TestFlushOk() {
	server := &StorageServer{
		fileIO: &fakeFileIO{},
	}
	server.Flush(context.Background(), "", "storageaddress")
}

func (s *FileStorageServerSuite) TestPutOpenErr() {
	server := &StorageServer{
		fileIO: &fakeFileIO{
			openStagingErr: errors.New("open staging error"),
		},
	}
	resolve := func(w io.Writer) (string, string, error) {
		return "", "", nil
	}
	_, _, err := server.Put(context.Background(), resolve, "", "storageaddress")
	s.EqualError(err, "open staging error")
}

func (s *FileStorageServerSuite) TestPutResolveErr() {
	f := &FakeFileIOFile{
		close: errors.New("close error"),
	}
	server := &StorageServer{
		fileIO: &fakeFileIO{
			openStaging: f,
		},
	}
	resolve := func(w io.Writer) (string, string, error) {
		return "", "", errors.New("resolver error")
	}
	_, _, err := server.Put(context.Background(), resolve, "", "storageaddress")
	s.EqualError(err, "resolver error\nclose error")
}

func (s *FileStorageServerSuite) TestPutResolveErrPreserved() {
	f := &FakeFileIOFile{
		close: errors.New("close file error"),
	}
	server := &StorageServer{
		fileIO: &fakeFileIO{
			openStaging: f,
		},
	}
	resolve := func(w io.Writer) (string, string, error) {
		return "", "", errors.New("resolver error")
	}
	_, _, err := server.Put(context.Background(), resolve, "", "storageaddress")
	s.EqualError(err, "resolver error\nclose file error")
}

func (s *FileStorageServerSuite) TestPutMkDirError() {
	f := &FakeFileIOFile{}
	server := &StorageServer{
		fileIO: &fakeFileIO{
			openStaging: f,
			mkdir:       errors.New("mkdir error"),
		},
	}
	resolve := func(w io.Writer) (string, string, error) {
		return "", "", nil
	}
	_, _, err := server.Put(context.Background(), resolve, "custom_dir", "storageaddress")
	s.EqualError(err, "mkdir error")
}

func (s *FileStorageServerSuite) TestPutMkDirErrorIgnored() {
	f := &FakeFileIOFile{}
	server := &StorageServer{
		fileIO: &fakeFileIO{
			openStaging: f,
			mkdir:       errors.New("mkdir error"),
		},
	}
	resolve := func(w io.Writer) (string, string, error) {
		return "", "", nil
	}
	// Since the `dir` parameter is blank, we don't attempt to create a custom dir
	_, _, err := server.Put(context.Background(), resolve, "", "storageaddress")
	s.NoError(err)
}

func (s *FileStorageServerSuite) TestPutMoveError() {
	f := &FakeFileIOFile{}
	server := &StorageServer{
		fileIO: &fakeFileIO{
			openStaging:   f,
			stagingToPerm: errors.New("staging to perm error"),
		},
	}
	resolve := func(w io.Writer) (string, string, error) {
		return "", "", nil
	}
	_, _, err := server.Put(context.Background(), resolve, "", "storageaddress")
	s.EqualError(err, "staging to perm error")
}

func (s *FileStorageServerSuite) TestPutOk() {
	f := &FakeFileIOFile{}
	ffi := &fakeFileIO{
		openStaging: f,
	}
	server := &StorageServer{
		fileIO: ffi,
	}
	resolve := func(w io.Writer) (string, string, error) {
		return "", "", nil
	}
	d, a, err := server.Put(context.Background(), resolve, "", "storageaddress")
	s.NoError(err)
	s.Equal("storageaddress", ffi.permanent)
	s.Equal("", d)
	s.Equal("storageaddress", a)
}

func (s *FileStorageServerSuite) TestPutChunked() {
	ctx := context.Background()
	f := &servertest.DummyChunkUtils{
		WriteErr: errors.New("write error"),
	}
	server := &StorageServer{
		chunker: f,
	}
	resolve := func(w io.Writer) (string, string, error) {
		return "", "", nil
	}

	_, _, err := server.PutChunked(ctx, resolve, "", "", 0)
	s.EqualError(err, "cache only supports pre-addressed chunked put commands")

	_, _, err = server.PutChunked(ctx, resolve, "", "storageaddress", 0)
	s.EqualError(err, "cache only supports pre-sized chunked put commands")

	_, _, err = server.PutChunked(ctx, resolve, "", "storageaddress", 25)
	s.EqualError(err, "write error")

	f.WriteErr = nil
	d, a, err := server.PutChunked(ctx, resolve, "dir", "storageaddress", 25)
	s.NoError(err)
	s.Require().Equal("dir", d)
	s.Require().Equal("storageaddress", a)
}

func (s *FileStorageServerSuite) TestPutOkDeferredAddress() {
	f := &FakeFileIOFile{}
	ffi := &fakeFileIO{
		openStaging: f,
	}
	server := &StorageServer{
		fileIO: ffi,
	}
	// In this test, the resolver function returns the dir and address
	// for the item in the cache.
	resolve := func(w io.Writer) (string, string, error) {
		return "mydir", "deferred", nil
	}
	// Note that we don't provide a dir and address here since the
	// resolver will provide it instead.
	d, a, err := server.Put(context.Background(), resolve, "", "")
	s.NoError(err)
	s.Equal("mydir/deferred", ffi.permanent)
	s.Equal("mydir", d)
	s.Equal("deferred", a)
}

func (s *FileStorageServerSuite) TestPutOkCleanupFailure() {
	f := &FakeFileIOFile{}
	server := &StorageServer{
		fileIO: &fakeFileIO{
			openStaging: f,
			remove:      errors.New("remove error that isn't caught"),
		},
	}
	resolve := func(w io.Writer) (string, string, error) {
		return "", "", nil
	}
	_, _, err := server.Put(context.Background(), resolve, "", "storageaddress")
	s.NoError(err)
}

func (s *FileStorageServerSuite) TestRemove() {
	ctx := context.Background()
	now := time.Now()
	nowbytes, err := now.MarshalJSON()
	s.Require().NoError(err)
	info := []byte(fmt.Sprintf(`{"chunk_size":64,"file_size":3232,"num_chunks":15,"complete":true,"mod_time":%s}`, string(nowbytes)))
	buf := bytes.NewBuffer(info)
	f := &FakeFileIOFile{
		contents: buf,
	}
	stat := &fakeFileStat{
		dir: false,
	}
	fileIO := &fakeFileIO{
		openStaging: f,
		statErr:     errors.New("stat error"),
		stat:        stat,
		remove:      errors.New("remove error"),
		removeAll:   errors.New("remove all error"),
	}
	server := &StorageServer{
		fileIO: fileIO,
	}
	err = server.Remove(ctx, "", "storageaddress")
	s.EqualError(err, "stat error")

	fileIO.statErr = nil
	err = server.Remove(ctx, "", "storageaddress")
	s.EqualError(err, "remove error")

	fileIO.remove = nil
	err = server.Remove(ctx, "", "storageaddress")
	s.NoError(err)

	buf = bytes.NewBuffer(info)
	f = &FakeFileIOFile{
		contents: buf,
	}
	fileIO.open = f
	stat.dir = true
	err = server.Remove(ctx, "", "storageaddress")
	s.EqualError(err, "remove all error")

	buf = bytes.NewBuffer(info)
	f = &FakeFileIOFile{
		contents: buf,
	}
	fileIO.open = f
	fileIO.removeAll = nil
	err = server.Remove(ctx, "", "storageaddress")
	s.NoError(err)
}

func (s *FileStorageServerSuite) TestUsage() {
	tempdir, err := os.MkdirTemp("", "")
	s.Require().NoError(err)
	defer func(path string) {
		removeErr := os.RemoveAll(path)
		if removeErr != nil {
			s.T().Logf("unable to remove temp directory: %s", removeErr.Error())
		}
	}(tempdir)

	fileContents1 := make([]byte, int64(10*datasize.KB))
	_, readErr := rand.Read(fileContents1)
	s.Require().NoError(readErr)
	fileContents2 := make([]byte, int64(20*datasize.KB))
	_, readErr = rand.Read(fileContents2)
	s.Require().NoError(readErr)
	fileContents3 := make([]byte, int64(30*datasize.KB))
	_, readErr = rand.Read(fileContents3)
	s.Require().NoError(readErr)
	fileContents4 := make([]byte, int64(5*datasize.KB))
	_, readErr = rand.Read(fileContents4)
	s.Require().NoError(readErr)
	fileContents5 := make([]byte, int64(15*datasize.KB))
	_, readErr = rand.Read(fileContents5)
	s.Require().NoError(readErr)
	dir1, err := os.MkdirTemp(tempdir, "dutest")
	s.Require().NoError(err)
	dir2, err := os.MkdirTemp(dir1, "another")
	s.Require().NoError(err)
	defer func(path string) {
		removeErr := os.RemoveAll(path)
		if removeErr != nil {
			s.T().Logf("unable to remove test directory: %s", removeErr.Error())
		}
	}(dir1)
	s.Require().NoError(err)
	err = os.WriteFile(filepath.Join(tempdir, "test1"), fileContents1, 0644)
	s.Require().NoError(err)
	err = os.WriteFile(filepath.Join(dir1, "test2"), fileContents2, 0644)
	s.Require().NoError(err)
	err = os.WriteFile(filepath.Join(dir1, "test3"), fileContents3, 0644)
	s.Require().NoError(err)
	err = os.WriteFile(filepath.Join(dir2, "test4"), fileContents4, 0644)
	s.Require().NoError(err)
	err = os.WriteFile(filepath.Join(dir2, "test5"), fileContents5, 0644)
	s.Require().NoError(err)

	server := &StorageServer{
		dir:          tempdir,
		cacheTimeout: time.Minute,
	}
	fsUsage, err := server.CalculateUsage()
	s.Require().NoError(err)
	s.Require().True(fsUsage.SizeBytes > datasize.ByteSize(0))
	s.Require().True(fsUsage.FreeBytes > datasize.ByteSize(0))
	s.Require().Equal(80*datasize.KB, fsUsage.UsedBytes)
}

func (s *FileStorageServerSuite) TestUsageTimeout() {
	tempdir, err := os.MkdirTemp("", "")
	s.Require().NoError(err)
	defer func(path string) {
		removeErr := os.RemoveAll(path)
		if removeErr != nil {
			s.T().Logf("unable to remove temp directory")
		}
	}(tempdir)

	fileContents1 := make([]byte, int64(10*datasize.KB))
	_, readErr := rand.Read(fileContents1)
	s.Require().NoError(readErr)
	fileContents2 := make([]byte, int64(20*datasize.KB))
	_, readErr = rand.Read(fileContents2)
	s.Require().NoError(readErr)
	fileContents3 := make([]byte, int64(30*datasize.KB))
	_, readErr = rand.Read(fileContents3)
	s.Require().NoError(readErr)
	fileContents4 := make([]byte, int64(5*datasize.KB))
	_, readErr = rand.Read(fileContents4)
	s.Require().NoError(readErr)
	fileContents5 := make([]byte, int64(15*datasize.KB))
	_, readErr = rand.Read(fileContents5)
	s.Require().NoError(readErr)
	dir1, err := os.MkdirTemp(tempdir, "dutest")
	s.Require().NoError(err)
	dir2, err := os.MkdirTemp(dir1, "another")
	s.Require().NoError(err)
	defer func(path string) {
		removeErr := os.RemoveAll(path)
		if removeErr != nil {
			s.T().Logf("unable to remove test directory: %s", removeErr.Error())
		}
	}(dir1)
	s.Require().NoError(err)
	err = os.WriteFile(filepath.Join(tempdir, "test1"), fileContents1, 0644)
	s.Require().NoError(err)
	err = os.WriteFile(filepath.Join(dir1, "test2"), fileContents2, 0644)
	s.Require().NoError(err)
	err = os.WriteFile(filepath.Join(dir1, "test3"), fileContents3, 0644)
	s.Require().NoError(err)
	err = os.WriteFile(filepath.Join(dir2, "test4"), fileContents4, 0644)
	s.Require().NoError(err)
	err = os.WriteFile(filepath.Join(dir2, "test5"), fileContents5, 0644)
	s.Require().NoError(err)

	server := &StorageServer{
		dir: tempdir,
	}
	fsUsage, err := server.CalculateUsage()
	s.Require().Error(err)
	s.Require().Equal(datasize.ByteSize(0), fsUsage.SizeBytes)
	s.Require().Equal(datasize.ByteSize(0), fsUsage.FreeBytes)
	s.Require().Equal(0*datasize.KB, fsUsage.UsedBytes)
}

func (s *FileStorageServerSuite) TestDiskUsage() {
	testFiles := 10
	testStr := []byte("hello world")

	expectedSize := 0

	for i := 0; i < testFiles; i++ {
		f, _ := os.CreateTemp("testdata", "*")
		_, writeErr := f.Write(testStr)
		s.Require().NoError(writeErr)
		expectedSize += len(testStr)

		defer func(name string) {
			removeErr := os.Remove(name)
			if removeErr != nil {
				s.T().Logf("unable to remove test file: %s", removeErr)
			}
		}(f.Name())
	}

	sz, err := diskUsage("testdata", time.Minute, time.Second)
	s.Require().NoError(err)
	s.Equal(uint64(expectedSize), uint64(sz))
}

func (s *FileStorageServerSuite) TestDiskUsageCacheTimeout() {
	testFiles := 10
	testStr := []byte("hello world")

	expectedSize := 0

	for i := 0; i < testFiles; i++ {
		f, _ := os.CreateTemp("testdata", "*")
		_, writeErr := f.Write(testStr)
		s.Require().NoError(writeErr)
		expectedSize += len(testStr)

		defer func(name string) {
			removeErr := os.Remove(name)
			if removeErr != nil {
				s.T().Logf("unable to remove test file: %s", removeErr.Error())
			}
		}(f.Name())
	}

	_, err := diskUsage("testdata", time.Nanosecond, time.Minute)
	s.Require().ErrorIs(err, cacheTimeoutErr)
}

func (s *FileStorageServerSuite) TestDiskUsageWalkTimeout() {
	testFiles := 10
	testStr := []byte("hello world")

	expectedSize := 0

	for i := 0; i < testFiles; i++ {
		f, _ := os.CreateTemp("testdata", "*")
		_, writeErr := f.Write(testStr)
		s.Require().NoError(writeErr)
		expectedSize += len(testStr)

		defer func(name string) {
			err := os.Remove(name)
			if err != nil {
				s.T().Logf("unable to remove test file: %s", err.Error())
			}
		}(f.Name())
	}

	_, err := diskUsage("testdata", time.Minute, time.Nanosecond)
	s.Require().ErrorIs(err, walkTimeoutErr)
}

func TestFileEnumerationSuite(t *testing.T) {
	suite.Run(t, &FileEnumerationSuite{})
}

type FileEnumerationSuite struct {
	suite.Suite

	tempDirHelper servertest.TempDirHelper
}

func (s *FileEnumerationSuite) SetupTest() {
	s.tempDirHelper = servertest.TempDirHelper{}
	s.Require().Nil(s.tempDirHelper.SetUp())
}

func (s *FileEnumerationSuite) TearDownTest() {
	s.Require().Nil(s.tempDirHelper.TearDown())
}

func createTempFile(dir, file, data string, c *testing.T) {
	err := os.MkdirAll(dir, 0700)
	require.NoError(c, err)

	temp := filepath.Join(dir, file)
	t, err := os.Create(temp)
	require.NoError(c, err)
	_, err = t.WriteString(data)
	require.NoError(c, err)
	err = t.Close()
	require.NoError(c, err)
}

func (s *FileEnumerationSuite) TestEnumerate() {
	ctx := context.Background()
	server := &StorageServer{
		dir:    s.tempDirHelper.Dir(),
		fileIO: &defaultFileIO{},
	}
	wn := &servertest.DummyWaiterNotifier{
		Ch: make(chan bool, 1),
	}
	server.chunker = &internal.DefaultChunkUtils{
		ChunkSize: 352,
		Server:    server,
		Waiter:    wn,
		Notifier:  wn,
	}

	// Create some files
	createTempFile(server.dir, "PACKAGES", "some data", s.T())
	createTempFile(filepath.Join(server.dir, "af"), "data.json", "{\"val\":\"test\"}", s.T())
	createTempFile(filepath.Join(server.dir, "af/test"), "data2.json", "{\"val\":\"test2\"}", s.T())

	// Create some chunked data
	resolve := func(w io.Writer) (string, string, error) {
		buf := bytes.NewBufferString(servertest.TestDESC)
		_, err := io.Copy(w, buf)
		return "", "", err
	}

	sz := uint64(len(servertest.TestDESC))
	_, _, err := server.PutChunked(ctx, resolve, "dir", "DESCRIPTION", sz)
	s.NoError(err)

	_, _, err = server.PutChunked(ctx, resolve, "", "DESCRIPTION2", sz)
	s.NoError(err)

	// Successfully enumerate files
	en, err := server.Enumerate(ctx)
	s.Require().NoError(err)
	s.Equal([]types.StoredItem{
		{
			Dir:     "",
			Address: "DESCRIPTION2",
			Chunked: true,
		},
		{
			Dir:     "dir",
			Address: "DESCRIPTION",
			Chunked: true,
		},
		{
			Dir:     "",
			Address: "PACKAGES",
		},
		{
			Dir:     "af",
			Address: "data.json",
		},
		{
			Dir:     "af/test",
			Address: "data2.json",
		},
	}, en)
}

func (s *FileEnumerationSuite) TestEnumeratePrefix() {
	ctx := context.Background()
	server := &StorageServer{
		dir:    s.tempDirHelper.Dir(),
		fileIO: &defaultFileIO{},
	}

	createTempFile(server.dir, "GIT_1_2_3.gob", "legacy", s.T())
	createTempFile(server.dir, "GIT_44_55_66.gob", "legacy", s.T())
	createTempFile(server.dir, "27_GIT_1_2_3.gob", "current", s.T())
	createTempFile(server.dir, "PACKAGES", "unrelated", s.T())
	createTempFile(filepath.Join(server.dir, "upsi"), "GIT_9_9_9.gob", "nested, not root", s.T())
	createTempFile(filepath.Join(server.dir, "GIT_dir"), "inner.gob", "inside the prefix", s.T())

	// Root-level prefix: matches the two flat legacy keys, plus everything under
	// a directory whose own name is within the prefix. It does NOT match the
	// same-named file under upsi/, whose key is "upsi/GIT_9_9_9.gob".
	en, err := server.EnumeratePrefix(ctx, "GIT_")
	s.Require().NoError(err)
	s.Equal([]types.StoredItem{
		{Dir: "", Address: "GIT_1_2_3.gob"},
		{Dir: "", Address: "GIT_44_55_66.gob"},
		{Dir: "GIT_dir", Address: "inner.gob"},
	}, en)

	// A prefix that descends into a directory.
	en, err = server.EnumeratePrefix(ctx, "upsi/GIT_")
	s.Require().NoError(err)
	s.Equal([]types.StoredItem{
		{Dir: "upsi", Address: "GIT_9_9_9.gob"},
	}, en)

	// A prefix matching nothing yields an empty slice, not an error.
	en, err = server.EnumeratePrefix(ctx, "NOPE_")
	s.Require().NoError(err)
	s.Len(en, 0)

	// An empty prefix is equivalent to Enumerate.
	en, err = server.EnumeratePrefix(ctx, "")
	s.Require().NoError(err)
	all, err := server.Enumerate(ctx)
	s.Require().NoError(err)
	s.Equal(all, en)
}

// TestEnumeratePrefixPrunesUnmatchedSubtrees asserts the performance property
// rather than assuming it.
//
// Pruning is invisible in the returned items: a full walk that filtered by key
// afterwards would produce byte-identical results, so no assertion on the item
// list can distinguish the two. The tripwire is an unreadable directory. The
// walker logs and swallows per-entry errors, so descending into one does not
// change the result either -- but it does emit a log record. Enumerate walks in
// and logs; EnumeratePrefix with a non-matching prefix must stay out and log
// nothing.
//
// Without this, dropping the fs.SkipDir would restore the full walk with every
// other test still green, which is exactly the silent regression this API exists
// to prevent.
func (s *FileEnumerationSuite) TestEnumeratePrefixPrunesUnmatchedSubtrees() {
	if os.Geteuid() == 0 {
		s.T().Skip("running as root: mode 0000 does not deny access, so the tripwire cannot arm")
	}

	ctx := context.Background()
	server := &StorageServer{
		dir:    s.tempDirHelper.Dir(),
		fileIO: &defaultFileIO{},
	}

	createTempFile(server.dir, "GIT_1_2_3.gob", "legacy", s.T())

	// A subtree the walk must not enter. Unreadable, so entering it produces a
	// log record we can detect.
	unreadable := filepath.Join(server.dir, "unreadable")
	createTempFile(unreadable, "buried.gob", "should never be visited", s.T())
	s.Require().Nil(os.Chmod(unreadable, 0o000))
	defer func() {
		// Restore so the suite's TearDownTest can remove the tree.
		s.Require().Nil(os.Chmod(unreadable, 0o700))
	}()

	// Enumerate walks into it and trips the wire.
	walkLogs := countLogRecords(func() { _, _ = server.Enumerate(ctx) })
	s.True(walkLogs > 0, "expected Enumerate to descend into the unreadable directory and log")

	// EnumeratePrefix prunes it and does not.
	prefixLogs := countLogRecords(func() {
		items, err := server.EnumeratePrefix(ctx, "GIT_")
		s.Require().NoError(err)
		s.Equal([]types.StoredItem{
			{Dir: "", Address: "GIT_1_2_3.gob"},
		}, items)
	})
	s.Equal(0, prefixLogs, "EnumeratePrefix descended into a subtree that cannot match the prefix")
}

// countLogRecords runs fn with the default slog logger swapped for one that
// counts records, and reports how many were emitted.
func countLogRecords(fn func()) int {
	counter := &countingHandler{}
	restore := slog.Default()
	slog.SetDefault(slog.New(counter))
	defer slog.SetDefault(restore)

	fn()
	return counter.records
}

type countingHandler struct {
	records int
}

func (h *countingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *countingHandler) Handle(_ context.Context, _ slog.Record) error {
	h.records++
	return nil
}

func (h *countingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *countingHandler) WithGroup(string) slog.Handler { return h }

func (s *FileEnumerationSuite) TestEnumerateWalkTimeout() {
	testFiles := 10
	testStr := []byte("hello world")

	expectedSize := 0

	for i := 0; i < testFiles; i++ {
		f, _ := os.CreateTemp("testdata", "*")
		_, writeErr := f.Write(testStr)
		s.Require().NoError(writeErr)
		expectedSize += len(testStr)

		defer func(name string) {
			err := os.Remove(name)
			if err != nil {
				s.T().Logf("unable to remove test file: %s", err.Error())
			}
		}(f.Name())
	}

	_, err := enumerate(context.Background(), "testdata", "", time.Nanosecond)
	s.Require().ErrorIs(err, walkTimeoutErr)
}

// TestEnumerateWalkTimeoutDoesNotLeakWalker covers the abandoned-walker case.
//
// The walker used to be handed a `stop` channel that its body never selected on,
// so when the reader gave up on the stall timeout the walker stayed blocked on a
// send forever, holding its goroutine and directory handles. That leaked once per
// timed-out listing, on exactly the oversized stores where the timeout fires.
//
// The tree must hold MORE than enumerateChanBuffer files. With fewer, the walker
// drains into the buffer and exits on its own, so there is no blocked send to
// leak and the test would pass whether or not the walker can be stopped. That is
// what made an earlier version of this test vacuous.
func (s *FileEnumerationSuite) TestEnumerateWalkTimeoutDoesNotLeakWalker() {
	dir := s.tempDirHelper.Dir()
	for i := range enumerateChanBuffer * 2 {
		createTempFile(dir, fmt.Sprintf("file-%d", i), "hello world", s.T())
	}

	// leaktest snapshots goroutines when it is called, so it has to be armed
	// after the fixture work above and before the call under test.
	defer leaktest.Check(s.T())()

	// A nanosecond stall timeout makes the reader give up immediately, while the
	// walker is still blocked trying to hand over item 257.
	_, err := enumerate(context.Background(), dir, "", time.Nanosecond)
	s.Require().ErrorIs(err, walkTimeoutErr)
}

// A cancelled walk that produces no matching items must still report the
// cancellation.
//
// This is the case the walker's send-side check cannot see: with a prefix that
// matches nothing, there is never a send to select on, so the walk used to run to
// completion and return an empty list and a NIL error. A caller that had already
// given up was told the store was empty, and on a large tree it waited out the
// whole walk to hear it.
func (s *FileEnumerationSuite) TestEnumerateCancelledWithNoMatchesReportsCancellation() {
	dir := s.tempDirHelper.Dir()
	createTempFile(dir, "PACKAGES", "some data", s.T())
	createTempFile(filepath.Join(dir, "af"), "data.json", "{}", s.T())

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// "nomatch" selects none of the files above, so no send is ever attempted.
	items, err := enumerate(ctx, dir, "nomatch", time.Minute)
	s.Require().ErrorIs(err, context.Canceled)
	s.Nil(items)
}

// The same for a prefix that DOES match: cancellation wins over the items, so a
// caller never gets a partial listing that reads as complete.
//
// Note this one passes on the pre-fix code too: with items to hand over, the
// walker's send-side ctx.Done() check already aborted the walk. It is here to pin
// that behaviour, not as coverage for the two checks added alongside it -- the
// test above is the one that fails without them.
func (s *FileEnumerationSuite) TestEnumerateCancelledDoesNotReturnPartialResults() {
	dir := s.tempDirHelper.Dir()
	for i := range enumerateChanBuffer * 2 {
		createTempFile(dir, fmt.Sprintf("file-%d", i), "hello world", s.T())
	}

	defer leaktest.Check(s.T())()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	items, err := enumerate(ctx, dir, "", time.Minute)
	s.Require().ErrorIs(err, context.Canceled)
	s.Nil(items)
}

// A context that ended is the caller's own doing in BOTH its forms, so neither is
// logged as a storage fault.
//
// enumerate returns ctx.Err(), which is DeadlineExceeded for a deadline context
// and Canceled for a cancel context. Guarding the log on Canceled alone left
// every timed-out listing reporting a fault, which is the noise this suppression
// exists to avoid.
func (s *FileEnumerationSuite) TestEnumerateDoesNotLogAnEndedContextAsAFault() {
	dir := s.tempDirHelper.Dir()
	createTempFile(dir, "PACKAGES", "some data", s.T())
	server := &StorageServer{dir: dir, fileIO: &defaultFileIO{}, walkTimeout: time.Minute}

	deadlined, cancelDeadline := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancelDeadline()
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	for _, tc := range []struct {
		ctx  context.Context
		want error
		desc string
	}{
		{ctx: deadlined, want: context.DeadlineExceeded, desc: "deadline"},
		{ctx: cancelled, want: context.Canceled, desc: "cancel"},
	} {
		logs := countLogRecords(func() {
			_, err := server.Enumerate(tc.ctx)
			s.ErrorIs(err, tc.want, "%s", tc.desc)

			_, err = server.EnumeratePrefix(tc.ctx, "PACK")
			s.ErrorIs(err, tc.want, "%s", tc.desc)
		})
		s.Equal(0, logs, "%s: logged an ended context as a storage fault", tc.desc)
	}

	// A real failure is still logged. The walk timeout is not the caller's doing.
	logs := countLogRecords(func() {
		_, err := server.Enumerate(context.Background())
		s.NoError(err)

		server.walkTimeout = time.Nanosecond
		_, err = server.Enumerate(context.Background())
		s.ErrorIs(err, walkTimeoutErr)
	})
	s.Equal(1, logs, "a walk timeout must still be reported")
}

func TestFileCopyMoveSuite(t *testing.T) {
	suite.Run(t, &FileCopyMoveSuite{})
}

type FileCopyMoveSuite struct {
	suite.Suite

	tempDirHelper servertest.TempDirHelper
}

func (s *FileCopyMoveSuite) SetupTest() {
	s.tempDirHelper = servertest.TempDirHelper{}
	s.Require().Nil(s.tempDirHelper.SetUp())
}

func (s *FileCopyMoveSuite) TearDownTest() {
	s.Require().Nil(s.tempDirHelper.TearDown())
}

func (s *FileCopyMoveSuite) TestCopyFail() {
	ctx := context.Background()
	f := &FakeFileIOFile{
		stat: &fakeFileStat{},
	}
	fi := &fakeFileIO{
		stat:    &fakeFileStat{},
		open:    f,
		openErr: errors.New("open error"),
	}
	serverSource := &StorageServer{
		fileIO: fi,
	}
	serverDest := &rsstorage.DummyStorageServer{
		PutErr: errors.New("put error"),
	}
	err := serverSource.Copy(ctx, "dir", "address", serverDest)
	s.Require().EqualError(err, "open error")

	fi.openErr = nil
	err = serverSource.Copy(ctx, "dir", "address", serverDest)
	s.Require().EqualError(err, "put error")
}

func (s *FileCopyMoveSuite) TestCopyReal() {
	ctx := context.Background()

	// Create both destination and source directories
	dirSource, err := os.MkdirTemp(s.tempDirHelper.Dir(), "a")
	s.Require().NoError(err)
	dirDest, err := os.MkdirTemp(s.tempDirHelper.Dir(), "b")
	s.Require().NoError(err)

	// Associated a server with each directory (source and destination)
	serverSource := &StorageServer{
		dir:    dirSource,
		fileIO: &defaultFileIO{},
	}
	wn := &servertest.DummyWaiterNotifier{
		Ch: make(chan bool, 1),
	}
	serverSource.chunker = &internal.DefaultChunkUtils{
		ChunkSize: 352,
		Server:    serverSource,
		Waiter:    wn,
		Notifier:  wn,
	}
	serverDest := &StorageServer{
		dir:    dirDest,
		fileIO: &defaultFileIO{},
	}
	serverDest.chunker = &internal.DefaultChunkUtils{
		ChunkSize: 352,
		Server:    serverDest,
		Waiter:    wn,
		Notifier:  wn,
	}

	// Create some files
	createTempFile(serverSource.dir, "PACKAGES", "some data", s.T())
	createTempFile(filepath.Join(serverSource.dir, "af"), "data.json", "{\"val\":\"test\"}", s.T())
	createTempFile(filepath.Join(serverSource.dir, "af/test"), "data2.json", "{\"val\":\"test2\"}", s.T())

	// Create some chunked data
	resolve := func(w io.Writer) (string, string, error) {
		buf := bytes.NewBufferString(servertest.TestDESC)
		_, err := io.Copy(w, buf)
		return "", "", err
	}
	sz := uint64(len(servertest.TestDESC))
	_, _, err = serverSource.PutChunked(ctx, resolve, "dir", "CHUNK", sz)
	s.NoError(err)
	_, _, err = serverSource.PutChunked(ctx, resolve, "", "CHUNK2", sz)
	s.NoError(err)

	// Successfully copy files
	err = serverSource.Copy(ctx, "", "PACKAGES", serverDest)
	s.Require().NoError(err)
	err = serverSource.Copy(ctx, "af", "data.json", serverDest)
	s.Require().NoError(err)
	err = serverSource.Copy(ctx, "af/test", "data2.json", serverDest)
	s.Require().NoError(err)
	err = serverSource.Copy(ctx, "dir", "CHUNK", serverDest)
	s.Require().NoError(err)
	err = serverSource.Copy(ctx, "", "CHUNK2", serverDest)
	s.Require().NoError(err)

	// Successfully enumerate files
	en, err := serverDest.Enumerate(ctx)
	s.Require().NoError(err)
	s.Equal([]types.StoredItem{
		{
			Dir:     "",
			Address: "CHUNK2",
			Chunked: true,
		},
		{
			Dir:     "dir",
			Address: "CHUNK",
			Chunked: true,
		},
		{
			Dir:     "",
			Address: "PACKAGES",
		},
		{
			Dir:     "af",
			Address: "data.json",
		},
		{
			Dir:     "af/test",
			Address: "data2.json",
		},
	}, en)

	// Read one chunk
	f, _, _, _, _, err := serverDest.Get(ctx, "", "CHUNK2")
	s.Require().NoError(err)
	b, err := io.ReadAll(f)
	s.Require().NoError(err)
	s.Require().Equal(servertest.TestDESC, string(b))

	// Files should still be on source
	en, err = serverSource.Enumerate(ctx)
	s.Require().NoError(err)
	s.Equal([]types.StoredItem{
		{
			Dir:     "",
			Address: "CHUNK2",
			Chunked: true,
		},
		{
			Dir:     "dir",
			Address: "CHUNK",
			Chunked: true,
		},
		{
			Dir:     "",
			Address: "PACKAGES",
		},
		{
			Dir:     "af",
			Address: "data.json",
		},
		{
			Dir:     "af/test",
			Address: "data2.json",
		},
	}, en)
}

func (s *FileCopyMoveSuite) TestMoveFail() {
	ctx := context.Background()
	f := &FakeFileIOFile{
		contents: bytes.NewBufferString("test"),
		stat:     &fakeFileStat{},
	}
	fi := &fakeFileIO{
		stat:    &fakeFileStat{},
		open:    f,
		openErr: errors.New("open error"),
	}
	serverSource := &StorageServer{
		fileIO: fi,
	}
	serverDest := &rsstorage.DummyStorageServer{
		PutErr: errors.New("put error"),
	}

	// Since serverSource and serverDest are of the same type, we first
	// attempt to use `os.Rename` to move the file. Since the file doesn't exist,
	// we fall back to copying, which errors when the file can't be opened
	err := serverSource.Move(ctx, "dir", "address", serverDest)
	s.Require().EqualError(err, "open error")

	// Next, we remove the open error, and fail on the `Put.
	fi.openErr = nil
	err = serverSource.Move(ctx, "dir", "address", serverDest)
	s.Require().EqualError(err, "put error")

	// Now, we remove the put error, but fail on removing the file
	serverDest.PutErr = nil
	fi.remove = errors.New("remove error")
	err = serverSource.Move(ctx, "dir", "address", serverDest)
	s.Require().EqualError(err, "remove error")

	// Now, we remove the put error, but fail on removing the file
	fi.remove = nil
	err = serverSource.Move(ctx, "dir", "address", serverDest)
	s.Require().NoError(err)
}

func (s *FileCopyMoveSuite) TestMoveReal() {
	ctx := context.Background()
	// Create both destination and source directories
	dirSource, err := os.MkdirTemp(s.tempDirHelper.Dir(), "a")
	s.Require().NoError(err)
	dirDest, err := os.MkdirTemp(s.tempDirHelper.Dir(), "b")
	s.Require().NoError(err)

	// Associated a server with each directory (source and destination)
	serverSource := &StorageServer{
		dir:    dirSource,
		fileIO: &defaultFileIO{},
	}
	wn := &servertest.DummyWaiterNotifier{
		Ch: make(chan bool, 1),
	}
	serverSource.chunker = &internal.DefaultChunkUtils{
		ChunkSize: 352,
		Server:    serverSource,
		Waiter:    wn,
		Notifier:  wn,
	}
	serverDest := &StorageServer{
		dir:    dirDest,
		fileIO: &defaultFileIO{},
	}
	serverDest.chunker = &internal.DefaultChunkUtils{
		ChunkSize: 352,
		Server:    serverDest,
		Waiter:    wn,
		Notifier:  wn,
	}

	// Create some files
	createTempFile(serverSource.dir, "PACKAGES", "some data", s.T())
	createTempFile(filepath.Join(serverSource.dir, "af"), "data.json", "{\"val\":\"test\"}", s.T())
	createTempFile(filepath.Join(serverSource.dir, "af/test"), "data2.json", "{\"val\":\"test2\"}", s.T())

	// Create some chunked data
	resolve := func(w io.Writer) (string, string, error) {
		buf := bytes.NewBufferString(servertest.TestDESC)
		_, err := io.Copy(w, buf)
		return "", "", err
	}
	sz := uint64(len(servertest.TestDESC))
	_, _, err = serverSource.PutChunked(ctx, resolve, "dir", "CHUNK", sz)
	s.NoError(err)
	_, _, err = serverSource.PutChunked(ctx, resolve, "", "CHUNK2", sz)
	s.NoError(err)

	// Successfully move files
	err = serverSource.Move(ctx, "", "PACKAGES", serverDest)
	s.Require().NoError(err)
	err = serverSource.Move(ctx, "af", "data.json", serverDest)
	s.Require().NoError(err)
	err = serverSource.Move(ctx, "af/test", "data2.json", serverDest)
	s.Require().NoError(err)
	err = serverSource.Move(ctx, "dir", "CHUNK", serverDest)
	s.Require().NoError(err)
	err = serverSource.Move(ctx, "", "CHUNK2", serverDest)
	s.Require().NoError(err)

	// Successfully enumerate files
	en, err := serverDest.Enumerate(ctx)
	s.Require().NoError(err)
	s.Equal([]types.StoredItem{
		{
			Dir:     "",
			Address: "CHUNK2",
			Chunked: true,
		},
		{
			Dir:     "dir",
			Address: "CHUNK",
			Chunked: true,
		},
		{
			Dir:     "",
			Address: "PACKAGES",
		},
		{
			Dir:     "af",
			Address: "data.json",
		},
		{
			Dir:     "af/test",
			Address: "data2.json",
		},
	}, en)

	// Read one chunk
	f, _, _, _, _, err := serverDest.Get(ctx, "dir", "CHUNK")
	s.Require().NoError(err)
	b, err := io.ReadAll(f)
	s.Require().NoError(err)
	s.Require().Equal(servertest.TestDESC, string(b))

	// Files should no longer be on source
	en, err = serverSource.Enumerate(ctx)
	s.Require().NoError(err)
	s.Equal([]types.StoredItem{}, en)
}

func (s *FileCopyMoveSuite) TestLocate() {
	server := &StorageServer{
		dir: "/some/test/dir",
	}
	s.Equal("/some/test/dir/dir/address", server.Locate("dir", "address"))
	s.Equal("/some/test/dir/address", server.Locate("", "address"))
}

func (s *FileStorageServerSuite) TestGetChunkedNoMetadata() {
	server := &StorageServer{
		fileIO: &fakeFileIO{
			open: &FakeFileIOFile{
				stat: &fakeFileStat{
					dir: true,
				},
			},
		},
		chunker: &servertest.DummyChunkUtils{
			ReadErr: rsstorage.ErrNoChunkMetadata,
		},
	}
	_, _, _, _, ok, err := server.Get(context.Background(), "", "storageaddress")
	s.False(ok)
	s.EqualError(err, "error reading chunked directory files for storageaddress: metadata not found for chunked asset")
	s.True(errors.Is(err, rsstorage.ErrNoChunkMetadata))
}
