package s3server

// Copyright (C) 2022 by RStudio, PBC

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/fortytw2/leaktest"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsstorage"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/internal/servertest"
	rtypes "github.com/rstudio/platform-lib/v4/pkg/rsstorage/types"
)

type S3StorageServerSuite struct {
	suite.Suite
}

func TestS3StorageServerSuite(t *testing.T) {
	suite.Run(t, &S3StorageServerSuite{})
}

type testReadCloser struct {
	io.Reader
	closed bool
}

func (r *testReadCloser) Close() error {
	r.closed = true
	return nil
}

type HeadResponse struct {
	err  error
	head *s3.HeadObjectOutput
}

type GetResponse struct {
	err error
	get *s3.GetObjectOutput
}

type fakeS3 struct {
	head         *s3.HeadObjectOutput
	headErr      error
	headRes      string
	headMap      map[string]HeadResponse
	get          *s3.GetObjectOutput
	getErr       error
	got          string
	getMap       map[string]GetResponse
	delete       *s3.DeleteObjectOutput
	deleteErr    error
	deleted      string
	upload       *manager.UploadOutput
	uploadErr    error
	uploaded     string
	bucket       string
	address      string
	moveTo       string
	moveError    error
	copyTo       string
	copyError    error
	list         []string
	listError    error
	listPrefixes []string
	bucketIn     *s3.CreateBucketInput
	bucketOut    *s3.CreateBucketOutput
	bucketErr    error
	delBucketErr error
	delBucketIn  *s3.DeleteBucketInput
	delBucketOut *s3.DeleteBucketOutput
}

func (s *fakeS3) KmsEncrypted() bool {
	return false
}

func (s *fakeS3) CreateBucket(ctx context.Context, input *s3.CreateBucketInput) (*s3.CreateBucketOutput, error) {
	if s.bucketErr == nil {
		s.bucketIn = input
	}
	return s.bucketOut, s.bucketErr
}

func (s *fakeS3) DeleteBucket(ctx context.Context, input *s3.DeleteBucketInput) (*s3.DeleteBucketOutput, error) {
	if s.delBucketErr == nil {
		s.delBucketIn = input
	}
	return s.delBucketOut, s.delBucketErr
}

func (s *fakeS3) HeadObject(ctx context.Context, input *s3.HeadObjectInput) (*s3.HeadObjectOutput, error) {
	if s.headMap != nil {
		if r, ok := s.headMap[*input.Key]; ok {
			return r.head, r.err
		}
		message := "not found"
		return nil, &types.NoSuchKey{Message: &message}
	}
	if s.headErr == nil {
		s.headRes = *input.Key
	}
	return s.head, s.headErr
}

func (s *fakeS3) GetObject(ctx context.Context, input *s3.GetObjectInput) (*s3.GetObjectOutput, error) {
	if s.getMap != nil {
		if r, ok := s.getMap[*input.Key]; ok {
			return r.get, r.err
		}
		message := "not found"
		return nil, &types.NoSuchKey{Message: &message}
	}
	if s.getErr == nil {
		s.got = *input.Key
	}
	return s.get, s.getErr
}

func (s *fakeS3) DeleteObject(ctx context.Context, input *s3.DeleteObjectInput) (*s3.DeleteObjectOutput, error) {
	if s.deleteErr == nil {
		if s.deleted != "" {
			s.deleted += "\n"
		}
		s.deleted += *input.Key
	}
	return s.delete, s.deleteErr
}

func (s *fakeS3) MoveObject(context context.Context, oldBucket, oldKey, newBucket, newKey string) (*s3.CopyObjectOutput, error) {
	if s.moveError == nil {
		s.moveTo = newKey
	}
	return nil, s.moveError
}

func (s *fakeS3) CopyObject(ctx context.Context, oldBucket, oldKey, newBucket, newKey string) (*s3.CopyObjectOutput, error) {
	if s.copyError == nil {
		s.copyTo = newKey
	}
	return nil, s.copyError
}

// ListObjects honors input.Prefix, the way S3 does.
//
// It deliberately filters rather than returning s.list wholesale: the whole
// point of prefix enumeration is that the filter is pushed down to the service,
// so a fake that ignored the prefix would let a caller that never sent one, or
// sent the wrong one, pass anyway. listPrefixes records what was asked for so a
// test can assert the pushdown happened at all.
func (s *fakeS3) ListObjects(ctx context.Context, input *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
	prefix := ""
	if input.Prefix != nil {
		prefix = *input.Prefix
	}
	s.listPrefixes = append(s.listPrefixes, prefix)

	var contents []types.Object

	for _, key := range s.list {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		contents = append(contents, types.Object{Key: &key})
	}

	return &s3.ListObjectsV2Output{
		Contents: contents,
	}, s.listError
}

func (s *fakeS3) Upload(ctx context.Context, input *s3.PutObjectInput, opFns ...func(uploader *manager.Uploader)) (*manager.UploadOutput, error) {
	if s.uploadErr == nil {
		buf := &bytes.Buffer{}
		_, err := io.Copy(buf, input.Body)
		if err != nil {
			return nil, err
		}
		s.uploaded = buf.String()
		s.bucket = *input.Bucket
		s.address = *input.Key

	}
	// If there's an upload error, copy anyway to ensure that the resolver runs
	_, _ = io.Copy(io.Discard, input.Body)
	return s.upload, s.uploadErr
}

func (s *S3StorageServerSuite) TestNew() {
	svc := &fakeS3{}
	wn := &servertest.DummyWaiterNotifier{}
	server := NewStorageServer(StorageServerArgs{
		Bucket:    "test",
		Prefix:    "prefix",
		Svc:       svc,
		ChunkSize: 4096,
		Waiter:    wn,
		Notifier:  wn,
	})
	s.Require().NotNil(server.(*StorageServer).copy)
	s.Require().NotNil(server.(*StorageServer).chunker)
	server.(*StorageServer).copy = nil
	server.(*StorageServer).chunker = nil
	s.Equal(&StorageServer{
		bucket: "test",
		prefix: "prefix",
		svc:    svc,
	}, server)

	s.Require().Equal("s3:test", server.Dir())
	s.Require().Equal(rsstorage.StorageTypeS3, server.Type())
}

func (s *S3StorageServerSuite) TestCheck() {
	now := time.Now()
	svc := &fakeS3{
		head: &s3.HeadObjectOutput{
			ContentLength: aws.Int64(45),
			LastModified:  aws.Time(now),
		},
	}
	server := &StorageServer{
		svc:    svc,
		prefix: "prefix",
	}

	ctx := context.Background()

	// Ok
	ok, chunked, sz, mod, err := server.Check(ctx, "dir", "address")
	s.Require().NoError(err)
	s.Require().Nil(chunked)
	s.Require().Equal(int64(45), sz)
	s.Require().Equal(now.Unix(), mod.Unix())
	s.Require().True(ok)
	s.Require().Equal("prefix/dir/address", svc.headRes)

	// Error
	svc.headErr = errors.New("head error")
	ok, chunked, sz, mod, err = server.Check(ctx, "dir", "address")
	s.Require().EqualError(err, "head error")
	s.Require().Nil(chunked)
	s.Require().Equal(int64(0), sz)
	s.Require().False(ok)
	s.Require().Equal(time.Time{}, mod)

	// Missing
	svc.headErr = &types.NoSuchKey{}
	ok, chunked, sz, mod, err = server.Check(ctx, "dir", "address")
	s.Require().NoError(err)
	s.Require().Nil(chunked)
	s.Require().Equal(int64(0), sz)
	s.Require().False(ok)
	s.Require().Equal(time.Time{}, mod)

	// Chunked - error in HeadObject
	svc.headErr = nil
	svc.headMap = map[string]HeadResponse{
		"prefix/dir/address/info.json": {
			err:  errors.New("info.json head error"),
			head: &s3.HeadObjectOutput{},
		},
	}
	ok, chunked, sz, mod, err = server.Check(ctx, "dir", "address")
	s.Require().Equal(time.Time{}, mod)
	s.Require().Error(err)
	s.Require().Regexp("^info.json head error$", err.Error())
	s.Require().Nil(chunked)
	s.Require().Equal(int64(0), sz)
	s.Require().False(ok)

	// Chunked - error getting info.json
	svc.headMap = map[string]HeadResponse{
		"prefix/dir/address/info.json": {
			head: &s3.HeadObjectOutput{},
		},
	}
	svc.getMap = map[string]GetResponse{
		"prefix/dir/address/info.json": {
			err: errors.New("info.json get error"),
			get: &s3.GetObjectOutput{},
		},
	}
	ok, chunked, sz, mod, err = server.Check(ctx, "dir", "address")
	s.Require().Error(err)
	s.Require().Regexp("^info.json get error$", err.Error())
	s.Require().Nil(chunked)
	s.Require().Equal(int64(0), sz)
	s.Require().False(ok)
	s.Require().Equal(time.Time{}, mod)

	// Chunked - error decoding info.json
	output := &testReadCloser{Reader: bytes.NewBufferString("bad[{")}
	svc.getMap = map[string]GetResponse{
		"prefix/dir/address/info.json": {
			get: &s3.GetObjectOutput{
				Body: output,
			},
		},
	}
	ok, chunked, sz, mod, err = server.Check(ctx, "dir", "address")
	s.Require().EqualError(err, "invalid character 'b' looking for beginning of value")
	s.Require().Nil(chunked)
	s.Require().Equal(int64(0), sz)
	s.Require().False(ok)
	s.Require().Equal(time.Time{}, mod)

	// Chunked - ok
	nowbytes, err := now.MarshalJSON()
	s.Require().NoError(err)
	info := []byte(fmt.Sprintf(`{"chunk_size":64,"file_size":3232,"num_chunks":15,"complete":true,"mod_time":%s}`, string(nowbytes)))
	output = &testReadCloser{Reader: bytes.NewBuffer(info)}
	svc.getMap = map[string]GetResponse{
		"prefix/dir/address/info.json": {
			get: &s3.GetObjectOutput{
				Body: output,
			},
		},
	}
	ok, chunked, sz, mod, err = server.Check(ctx, "dir", "address")
	s.Require().NoError(err)
	s.Require().NotNil(chunked)
	s.Require().Equal(int64(3232), sz)
	s.Require().True(ok)
	s.Require().NotEqual(time.Time{}, mod)
}

func (s *S3StorageServerSuite) TestGet() {
	output := &testReadCloser{Reader: bytes.NewBufferString("test output")}
	now := time.Now()
	svc := &fakeS3{
		get: &s3.GetObjectOutput{
			Body:          output,
			ContentLength: aws.Int64(45),
			LastModified:  aws.Time(now),
		},
	}
	server := &StorageServer{
		svc:    svc,
		prefix: "prefix",
	}
	ctx := context.Background()

	// Ok
	rs, ch, sz, mod, ok, err := server.Get(ctx, "dir", "address")
	s.Require().NoError(err)
	s.Require().IsType(&testReadCloser{}, rs)
	s.Require().Nil(ch)
	s.Require().Equal(int64(45), sz)
	s.Require().Equal(now.Unix(), mod.Unix())
	s.Require().True(ok)
	s.Require().Equal("prefix/dir/address", svc.got)

	// Error
	svc.getErr = errors.New("get error")
	rs, _, sz, mod, ok, err = server.Get(ctx, "dir", "address")
	s.Require().EqualError(err, "get error")
	s.Require().Nil(rs)
	s.Require().Equal(int64(0), sz)
	s.Require().False(ok)
	s.Require().Equal(time.Time{}, mod)

	// Missing
	svc.getErr = &types.NoSuchKey{}
	svc.headErr = &types.NoSuchKey{}
	rs, _, sz, mod, ok, err = server.Get(ctx, "dir", "address")
	s.Require().NoError(err)
	s.Require().Nil(rs)
	s.Require().Equal(int64(0), sz)
	s.Require().False(ok)
	s.Require().Equal(time.Time{}, mod)

	// Chunked - error in HeadObject
	svc.headErr = nil
	svc.headMap = map[string]HeadResponse{
		"prefix/dir/address/info.json": {
			err:  errors.New("info.json head error"),
			head: &s3.HeadObjectOutput{},
		},
	}
	rs, _, sz, mod, ok, err = server.Get(ctx, "dir", "address")
	s.Require().Error(err)
	s.Require().Regexp("^info.json head error$", err.Error())
	s.Require().Nil(rs)
	s.Require().Equal(int64(0), sz)
	s.Require().False(ok)
	s.Require().Equal(time.Time{}, mod)

	// Chunked - error reading chunks
	svc.headMap = map[string]HeadResponse{
		"prefix/dir/address/info.json": {
			head: &s3.HeadObjectOutput{},
		},
	}
	chunker := &servertest.DummyChunkUtils{
		Read: output,
		ReadCh: &rtypes.ChunksInfo{
			Complete: true,
		},
		ReadSz:  5454,
		ReadMod: now,
		ReadErr: errors.New("chunk read error"),
	}
	server.chunker = chunker
	rs, _, sz, mod, ok, err = server.Get(ctx, "dir", "address")
	s.Require().EqualError(err, "error reading chunked directory files for address: chunk read error")
	s.Require().Nil(rs)
	s.Require().Equal(int64(0), sz)
	s.Require().False(ok)
	s.Require().Equal(time.Time{}, mod)

	// Chunked - ok
	chunker.ReadErr = nil
	rs, ch, sz, mod, ok, err = server.Get(ctx, "dir", "address")
	s.Require().NoError(err)
	s.Require().Equal(output, rs)
	s.Require().Equal(&rtypes.ChunksInfo{
		Complete: true,
	}, ch)
	s.Require().Equal(int64(5454), sz)
	s.Require().Equal(now, mod)
	s.Require().True(ok)
}

func (s *S3StorageServerSuite) TestPut() {
	defer leaktest.Check(s.T())()

	input := bytes.NewBufferString("test input")
	resolver := func(w io.Writer) (string, string, error) {
		_, err := io.Copy(w, input)
		return "", "", err
	}
	svc := &fakeS3{
		upload: &manager.UploadOutput{},
	}
	server := &StorageServer{
		svc:    svc,
		bucket: "test-bucket",
		prefix: "prefix",
	}
	ctx := context.Background()

	// Ok
	d, a, err := server.Put(ctx, resolver, "dir", "address")
	s.Require().NoError(err)
	s.Require().Regexp("^prefix/temp/.*$", svc.address)
	s.Require().Equal("test-bucket", svc.bucket)
	s.Require().Equal("test input", svc.uploaded)
	s.Equal("dir", d)
	s.Equal("address", a)

	// Error
	svc.uploadErr = errors.New("upload error")
	_, _, err = server.Put(ctx, resolver, "dir", "address")
	s.Require().EqualError(err, "upload error")

	// Resolve error
	svc.uploadErr = errors.New("upload error (should not be returned)")
	resolver = func(w io.Writer) (string, string, error) {
		return "", "", errors.New("resolver error")
	}
	_, _, err = server.Put(ctx, resolver, "dir", "address")
	s.Require().EqualError(err, "resolver error")
}

func (s *S3StorageServerSuite) TestPutDeferredAddress() {
	defer leaktest.Check(s.T())()

	input := bytes.NewBufferString("test input")
	resolver := func(w io.Writer) (string, string, error) {
		_, err := io.Copy(w, input)
		return "mydir", "deferred_address", err
	}
	svc := &fakeS3{
		upload: &manager.UploadOutput{},
	}
	server := &StorageServer{
		svc:    svc,
		bucket: "test-bucket",
		prefix: "prefix",
	}
	ctx := context.Background()

	// Ok
	// the dir and address are obtained from the resolver
	//    and stored on the svc object
	d, a, err := server.Put(ctx, resolver, "", "")
	s.Require().NoError(err)
	s.Require().NotEqual("prefix/mydir/deferred_address", svc.address)
	s.Require().Equal("test-bucket", svc.bucket)
	s.Require().Equal("test input", svc.uploaded)
	s.Require().Equal("prefix/mydir/deferred_address", svc.moveTo)
	s.Equal("mydir", d)
	s.Equal("deferred_address", a)

	// Error
	svc.moveError = errors.New("move error")
	_, _, err = server.Put(ctx, resolver, "", "")
	s.Require().EqualError(err, "move error")
}

func (s *S3StorageServerSuite) TestRemove() {
	svc := &fakeS3{
		headMap: map[string]HeadResponse{
			"dir/address": {
				err: errors.New("check error"),
			},
		},
	}
	server := &StorageServer{
		svc: svc,
	}
	ctx := context.Background()

	// Check error
	err := server.Remove(ctx, "dir", "address")
	s.Require().EqualError(err, "check error")
	s.Require().Equal("", svc.deleted)

	// Asset missing
	svc.headMap = map[string]HeadResponse{
		"dir/address": {
			head: &s3.HeadObjectOutput{
				LastModified:  aws.Time(time.Now()),
				ContentLength: aws.Int64(3232),
			},
		},
		"prefix/dir/address": {
			head: &s3.HeadObjectOutput{
				LastModified:  aws.Time(time.Now()),
				ContentLength: aws.Int64(3232),
			},
		},
	}
	err = server.Remove(ctx, "dir", "address_missing")
	s.Require().NoError(err)
	s.Require().Equal("", svc.deleted)

	// No prefix, ok
	err = server.Remove(ctx, "dir", "address")
	s.Require().NoError(err)
	s.Require().Equal("dir/address", svc.deleted)

	// Ok
	server.prefix = "prefix"
	svc.deleted = ""
	err = server.Remove(ctx, "dir", "address")
	s.Require().NoError(err)
	s.Require().Equal("prefix/dir/address", svc.deleted)

	// Delete Error
	svc.deleteErr = errors.New("delete error")
	err = server.Remove(ctx, "dir", "address")
	s.Require().EqualError(err, "delete error")

	// Delete Error (chunked)
	svc.headMap = map[string]HeadResponse{
		"prefix/dir/address/info.json": {
			head: &s3.HeadObjectOutput{
				LastModified:  aws.Time(time.Now()),
				ContentLength: aws.Int64(3232),
			},
		},
	}
	now := time.Now()
	nowbytes, err := now.MarshalJSON()
	s.Require().NoError(err)
	info := []byte(fmt.Sprintf(`{"chunk_size":64,"file_size":3232,"num_chunks":15,"complete":true,"mod_time":%s}`, string(nowbytes)))
	output := &testReadCloser{Reader: bytes.NewBuffer(info)}
	svc.getMap = map[string]GetResponse{
		"prefix/dir/address/info.json": {
			get: &s3.GetObjectOutput{
				Body: output,
			},
		},
	}
	err = server.Remove(ctx, "dir", "address")
	s.Require().EqualError(err, "delete error")

	// Ok (chunked)
	svc.deleteErr = nil
	output = &testReadCloser{Reader: bytes.NewBuffer(info)}
	svc.getMap = map[string]GetResponse{
		"prefix/dir/address/info.json": {
			get: &s3.GetObjectOutput{
				Body: output,
			},
		},
	}
	err = server.Remove(ctx, "dir", "address")
	s.Require().NoError(err)
	s.Require().Equal(""+
		"prefix/dir/address\n"+
		"prefix/dir/address/00000001\n"+
		"prefix/dir/address/00000002\n"+
		"prefix/dir/address/00000003\n"+
		"prefix/dir/address/00000004\n"+
		"prefix/dir/address/00000005\n"+
		"prefix/dir/address/00000006\n"+
		"prefix/dir/address/00000007\n"+
		"prefix/dir/address/00000008\n"+
		"prefix/dir/address/00000009\n"+
		"prefix/dir/address/00000010\n"+
		"prefix/dir/address/00000011\n"+
		"prefix/dir/address/00000012\n"+
		"prefix/dir/address/00000013\n"+
		"prefix/dir/address/00000014\n"+
		"prefix/dir/address/00000015\n"+
		"prefix/dir/address/info.json", svc.deleted)
}

func (s *S3StorageServerSuite) TestEnumerateError() {
	svc := &fakeS3{
		listError: errors.New("list error"),
	}
	server := &StorageServer{
		svc: svc,
	}
	_, err := server.Enumerate(context.Background())
	s.Require().EqualError(err, "list error")
}

// TestEnumeratePrefixPushesPrefixDown asserts the property the whole API exists
// for: the filter reaches S3, so S3 returns only matching keys instead of the
// caller receiving the bucket and discarding most of it.
func (s *S3StorageServerSuite) TestEnumeratePrefixPushesPrefixDown() {
	svc := &fakeS3{
		list: []string{
			"GIT_1_2_3.gob",
			"GIT_44_55_66.gob",
			"27_GIT_1_2_3.gob",
			"upsi/GIT_9_9_9.gob",
			"PACKAGES",
		},
	}
	server := &StorageServer{svc: svc}

	en, err := server.EnumeratePrefix(context.Background(), "GIT_")
	s.Require().NoError(err)
	s.Equal([]rtypes.StoredItem{
		{Dir: "", Address: "GIT_1_2_3.gob"},
		{Dir: "", Address: "GIT_44_55_66.gob"},
	}, en)

	// The prefix was sent to S3 rather than applied after the fact.
	s.Equal([]string{"GIT_"}, svc.listPrefixes)
}

// TestEnumeratePrefixWithBucketPrefix covers the configured-prefix case, which is
// where Enumerate is subtly wrong.
//
// Enumerate leaves the bucket prefix attached to Dir while Get, Check and Remove
// all join it themselves, so its items are not round-trippable on a prefixed
// server: passing one back addresses prefix/prefix/... and, because Remove
// returns nil for a missing object, silently does nothing. EnumeratePrefix
// strips it, so what comes out can go straight back in.
func (s *S3StorageServerSuite) TestEnumeratePrefixWithBucketPrefix() {
	svc := &fakeS3{
		list: []string{
			"myprefix/GIT_1_2_3.gob",
			"myprefix/nested/GIT_7_8_9.gob",
			"myprefix/PACKAGES",
			// Another tenant sharing the bucket. Must never be returned.
			"otherprefix/GIT_0_0_0.gob",
		},
	}
	// Remove checks for the object first, so the round-trip assertion below needs
	// a head response at the fully-joined key.
	svc.headMap = map[string]HeadResponse{
		"myprefix/nested/GIT_7_8_9.gob": {
			head: &s3.HeadObjectOutput{
				ContentLength: aws.Int64(12),
				LastModified:  aws.Time(time.Now()),
			},
		},
	}
	server := &StorageServer{svc: svc, prefix: "myprefix"}

	en, err := server.EnumeratePrefix(context.Background(), "GIT_")
	s.Require().NoError(err)
	s.Equal([]rtypes.StoredItem{
		{Dir: "", Address: "GIT_1_2_3.gob"},
	}, en)

	// The bucket prefix and the caller's prefix were combined for the service.
	s.Equal([]string{"myprefix/GIT_"}, svc.listPrefixes)

	// Dir is relative to the server, so it round-trips through Remove.
	en, err = server.EnumeratePrefix(context.Background(), "nested/GIT_")
	s.Require().NoError(err)
	s.Equal([]rtypes.StoredItem{
		{Dir: "nested", Address: "GIT_7_8_9.gob"},
	}, en)

	s.Require().Nil(server.Remove(context.Background(), en[0].Dir, en[0].Address))
	s.Equal("myprefix/nested/GIT_7_8_9.gob", svc.deleted)
}

func (s *S3StorageServerSuite) TestEnumeratePrefixError() {
	svc := &fakeS3{listError: errors.New("list error")}
	server := &StorageServer{svc: svc}
	_, err := server.EnumeratePrefix(context.Background(), "GIT_")
	s.Require().EqualError(err, "list error")
}

func (s *S3StorageServerSuite) TestEnumerateOk() {
	svc := &fakeS3{
		list: []string{
			"dir/address",
			"dir/address2",
			"nodir",
			"dir/2/address1",
			"dir/address3/00000001",
			"dir/address3/00000002",
			"dir/address3/00000003",
			"dir/address3/info.json",
			"somechunk/00000001",
			"somechunk/info.json",
			"somechunk/00000002",
			"somechunk/00000003",
			"somechunk/00000004",
		},
	}
	server := &StorageServer{
		svc: svc,
	}
	en, err := server.Enumerate(context.Background())
	s.Require().NoError(err)
	s.Equal([]rtypes.StoredItem{
		{
			Dir:     "dir",
			Address: "address3",
			Chunked: true,
		},
		{
			Dir:     "",
			Address: "somechunk",
			Chunked: true,
		},
		{
			Dir:     "dir",
			Address: "address",
		},
		{
			Dir:     "dir",
			Address: "address2",
		},
		{
			Dir:     "",
			Address: "nodir",
		},
		{
			Dir:     "dir/2",
			Address: "address1",
		},
	}, en)
}

type fakeMoveOrCopy struct {
	result error
	ops    []string
}

func (f *fakeMoveOrCopy) Operation(ctx context.Context, bucket, path, newBucket, newPath string) (*s3.CopyObjectOutput, error) {
	if f.ops != nil {
		f.ops = append(f.ops, fmt.Sprintf("%s-%s-%s-%s", bucket, path, newBucket, newPath))
	}
	return nil, f.result
}

func (s *S3StorageServerSuite) TestInternalMoveOrCopy() {
	sourceServer := &StorageServer{
		bucket: "bucketA",
		prefix: "prefixA",
		svc: &fakeS3{
			head: &s3.HeadObjectOutput{
				ContentLength: aws.Int64(4242),
				LastModified:  aws.Time(time.Now()),
			},
		},
	}
	destServer := &StorageServer{
		bucket: "bucketB",
		prefix: "prefixB",
	}
	op := &fakeMoveOrCopy{
		result: errors.New("copy error"),
		ops:    make([]string, 0),
	}
	ctx := context.Background()

	err := sourceServer.moveOrCopy(ctx, "dir", "address", destServer, op.Operation)
	s.Require().EqualError(err, "copy error")
	s.Require().Equal([]string{"bucketA-prefixA/dir/address-bucketB-prefixB/dir/address"}, op.ops)

	op.ops = make([]string, 0)
	op.result = nil
	destServer.prefix = ""
	err = sourceServer.moveOrCopy(ctx, "", "address", destServer, op.Operation)
	s.Require().NoError(err)
	s.Require().Equal([]string{"bucketA-prefixA/address-bucketB-address"}, op.ops)
}

// Test scenario where we copy from S3 -> S3. The S3-specific copy
// operation succeeds immediately.
func (s *S3StorageServerSuite) TestCopyViaS3() {
	opCopy := &fakeMoveOrCopy{
		ops: make([]string, 0),
	}
	sourceServer := &StorageServer{
		bucket: "a-test-bucket",
		prefix: "some/prefix",
		copy:   opCopy.Operation,
		svc: &fakeS3{
			head: &s3.HeadObjectOutput{
				ContentLength: aws.Int64(4242),
				LastModified:  aws.Time(time.Now()),
			},
		},
	}
	destServer := &StorageServer{
		bucket: "b-test-bucket",
		prefix: "another-place",
	}
	err := sourceServer.Copy(context.Background(), "dir", "address", destServer)
	s.Require().NoError(err)
	s.Require().Equal([]string{"a-test-bucket-some/prefix/dir/address-b-test-bucket-another-place/dir/address"}, opCopy.ops)
}

// Test scenario where we copy from S3 -> S3. The S3-specific copy
// operation fails, but we succeed by performing a slower `Get` + `Put`
// operation.
func (s *S3StorageServerSuite) TestCopyViaS3Fallback() {
	// The copy operation attempt will fail, but the fallback to `Get` + `Put`
	// should succeed.
	opCopy := &fakeMoveOrCopy{
		ops:    make([]string, 0),
		result: errors.New("no go"),
	}
	output := &testReadCloser{Reader: bytes.NewBufferString("test output")}
	now := time.Now()
	svc := &fakeS3{
		get: &s3.GetObjectOutput{
			Body:          output,
			ContentLength: aws.Int64(45),
			LastModified:  aws.Time(now),
		},
		head: &s3.HeadObjectOutput{
			ContentLength: aws.Int64(4242),
			LastModified:  aws.Time(time.Now()),
		},
	}
	sourceServer := &StorageServer{
		bucket: "a-test-bucket",
		prefix: "some/prefix",
		copy:   opCopy.Operation,
		svc:    svc,
	}
	destServer := &StorageServer{
		bucket: "b-test-bucket",
		prefix: "another-place",
		svc:    svc,
	}
	err := sourceServer.Copy(context.Background(), "dir", "address", destServer)
	s.Require().NoError(err)
	s.Require().Equal([]string{"a-test-bucket-some/prefix/dir/address-b-test-bucket-another-place/dir/address"}, opCopy.ops)
	s.Require().Equal("test output", svc.uploaded)
	s.Require().True(output.closed)
}

// Test scenario where we copy from S3 to a non-S3 storage system.
// This scenario always uses a `Get` + `Put` operation.
func (s *S3StorageServerSuite) TestCopyNoS3() {
	ctx := context.Background()
	output := &testReadCloser{Reader: bytes.NewBufferString("test output")}
	now := time.Now()
	svc := &fakeS3{
		get: &s3.GetObjectOutput{
			Body:          output,
			ContentLength: aws.Int64(45),
			LastModified:  aws.Time(now),
		},
	}
	sourceServer := &StorageServer{
		bucket: "a-test-bucket",
		prefix: "some/prefix",
		svc:    svc,
	}

	// The destination server is not of type `SetStorageServer`, so we won't attempt
	// an S3-specific copy operation.
	destServer := &rsstorage.DummyStorageServer{
		PutErr: errors.New("put error"),
	}

	// Asset does not exist
	svc.getErr = &types.NoSuchKey{}
	svc.headErr = &types.NoSuchKey{}
	err := sourceServer.Copy(ctx, "dir", "address", destServer)
	s.Require().Error(err)
	s.Require().Regexp("^the S3 object .* does not exist$", err.Error())

	// Error getting asset
	svc.getErr = errors.New("some other error")
	err = sourceServer.Copy(ctx, "dir", "address", destServer)
	s.Require().EqualError(err, "some other error")

	// Put error
	svc.getErr = nil
	err = sourceServer.Copy(ctx, "dir", "address", destServer)
	s.Require().EqualError(err, "put error")

	destServer.PutErr = nil
	err = sourceServer.Copy(ctx, "dir", "address", destServer)
	s.Require().NoError(err)
	s.Require().True(output.closed)
}

// Test scenario where we move from S3 -> S3. The S3-specific copy
// operation succeeds, then the source is removed.
func (s *S3StorageServerSuite) TestMoveViaS3() {
	opCopy := &fakeMoveOrCopy{
		ops: make([]string, 0),
	}
	svc := &fakeS3{
		head: &s3.HeadObjectOutput{
			ContentLength: aws.Int64(4242),
			LastModified:  aws.Time(time.Now()),
		},
	}
	sourceServer := &StorageServer{
		bucket: "a-test-bucket",
		prefix: "some/prefix",
		copy:   opCopy.Operation,
		svc:    svc,
	}
	destServer := &StorageServer{
		bucket: "b-test-bucket",
		prefix: "another-place",
	}

	err := sourceServer.Move(context.Background(), "dir", "address", destServer)
	s.Require().NoError(err)
	s.Require().Equal([]string{"a-test-bucket-some/prefix/dir/address-b-test-bucket-another-place/dir/address"}, opCopy.ops)
	s.Require().Equal("some/prefix/dir/address", svc.deleted)
	s.Require().Equal("", svc.uploaded)
}

// Test scenario where we move from S3 -> S3. The S3-specific copy
// operation fails, so we copy with a `Get` + `Put` operation, then
// remove the source.
func (s *S3StorageServerSuite) TestMoveViaS3CopyFallback() {
	opCopy := &fakeMoveOrCopy{
		ops:    make([]string, 0),
		result: errors.New("no go"),
	}
	output := &testReadCloser{Reader: bytes.NewBufferString("test output")}
	now := time.Now()
	svc := &fakeS3{
		get: &s3.GetObjectOutput{
			Body:          output,
			ContentLength: aws.Int64(45),
			LastModified:  aws.Time(now),
		},
		head: &s3.HeadObjectOutput{
			ContentLength: aws.Int64(45),
			LastModified:  aws.Time(now),
		},
	}
	sourceServer := &StorageServer{
		bucket: "a-test-bucket",
		prefix: "some/prefix",
		copy:   opCopy.Operation,
		svc:    svc,
	}
	destServer := &StorageServer{
		bucket: "b-test-bucket",
		prefix: "another-place",
		svc:    svc,
	}
	err := sourceServer.Move(context.Background(), "dir", "address", destServer)
	s.Require().NoError(err)
	s.Require().Equal([]string{"a-test-bucket-some/prefix/dir/address-b-test-bucket-another-place/dir/address"}, opCopy.ops)
	s.Require().Equal("test output", svc.uploaded)
	s.Require().Equal("some/prefix/dir/address", svc.deleted)
	s.Require().True(output.closed)
}

// failingChunker fails every chunked read.
type failingChunker struct{}

func (failingChunker) WriteChunked(context.Context, string, string, uint64, rtypes.Resolver) error {
	return errors.New("write not supported")
}

func (failingChunker) ReadChunked(context.Context, string, string) (io.ReadCloser, *rtypes.ChunksInfo, int64, time.Time, error) {
	return nil, nil, 0, time.Time{}, errors.New("read failed")
}

// Test scenario where we move a chunked asset from S3 -> S3 and the copy
// fails partway through. The source must be left complete: nothing is
// deleted, so the asset can still be read from the source.
func (s *S3StorageServerSuite) TestMoveViaS3ChunkedPartialFailure() {
	info := `{"chunk_size":10,"file_size":30,"num_chunks":3,"complete":true}`
	svc := &fakeS3{
		headMap: map[string]HeadResponse{
			"some/prefix/dir/address/info.json": {head: &s3.HeadObjectOutput{
				ContentLength: aws.Int64(int64(len(info))),
				LastModified:  aws.Time(time.Now()),
			}},
		},
		getMap: map[string]GetResponse{
			"some/prefix/dir/address/info.json": {get: &s3.GetObjectOutput{
				Body: &testReadCloser{Reader: bytes.NewBufferString(info)},
			}},
		},
	}

	// The server-side copy succeeds for info.json and the first chunk, then
	// fails on the second chunk.
	var ops []string
	copyOp := func(ctx context.Context, bucket, path, newBucket, newPath string) (*s3.CopyObjectOutput, error) {
		ops = append(ops, path)
		if strings.HasSuffix(path, "/00000002") {
			return nil, errors.New("copy failed")
		}
		return nil, nil
	}

	sourceServer := &StorageServer{
		bucket:  "a-test-bucket",
		prefix:  "some/prefix",
		copy:    copyOp,
		svc:     svc,
		chunker: failingChunker{},
	}
	destServer := &StorageServer{
		bucket: "b-test-bucket",
		prefix: "another-place",
	}

	// The fallback `Get` + `Put` also fails, so the move fails.
	err := sourceServer.Move(context.Background(), "dir", "address", destServer)
	s.Require().Error(err)
	s.Require().Regexp("^.*read failed$", err.Error())
	s.Require().Equal([]string{
		"some/prefix/dir/address/info.json",
		"some/prefix/dir/address/00000001",
		"some/prefix/dir/address/00000002",
	}, ops)
	s.Require().Equal("", svc.deleted)
}

// Test scenario where we move from S3 to a non-S3 storage system.
// This scenario always uses a `Get` + `Put` operation followed by a
// `Remove`.
func (s *S3StorageServerSuite) TestMoveNoS3() {
	ctx := context.Background()
	output := &testReadCloser{Reader: bytes.NewBufferString("test output")}
	now := time.Now()
	svc := &fakeS3{
		get: &s3.GetObjectOutput{
			Body:          output,
			ContentLength: aws.Int64(45),
			LastModified:  aws.Time(now),
		},
		head: &s3.HeadObjectOutput{
			ContentLength: aws.Int64(45),
			LastModified:  aws.Time(now),
		},
		deleteErr: errors.New("delete error"),
	}
	sourceServer := &StorageServer{
		bucket: "a-test-bucket",
		prefix: "some/prefix",
		svc:    svc,
	}
	// The destination server is not of type `SetStorageServer`, so we won't attempt
	// an S3-specific move operation.
	destServer := &rsstorage.DummyStorageServer{
		PutErr: errors.New("put error"),
	}
	err := sourceServer.Move(ctx, "dir", "address", destServer)
	s.Require().EqualError(err, "put error")

	destServer.PutErr = nil
	err = sourceServer.Move(ctx, "dir", "address", destServer)
	s.Require().EqualError(err, "delete error")

	svc.deleteErr = nil
	err = sourceServer.Move(ctx, "dir", "address", destServer)
	s.Require().NoError(err)
	s.Require().True(output.closed)
}

func (s *S3StorageServerSuite) TestLocate() {
	server := &StorageServer{
		bucket: "a-test-bucket",
		prefix: "some/prefix",
	}
	s.Equal("s3://a-test-bucket/some/prefix/dir/address", server.Locate("dir", "address"))
	s.Equal("s3://a-test-bucket/some/prefix/address", server.Locate("", "address"))

	server = &StorageServer{
		bucket: "a-test-bucket",
	}
	s.Equal("s3://a-test-bucket/dir/address", server.Locate("dir", "address"))
	s.Equal("s3://a-test-bucket/address", server.Locate("", "address"))
}

func (s *S3StorageServerSuite) TestUsage() {
	svc := &fakeS3{}
	wn := &servertest.DummyWaiterNotifier{}
	server := NewStorageServer(StorageServerArgs{
		Bucket:    "testbucket",
		Prefix:    "prefix",
		Svc:       svc,
		ChunkSize: 4096,
		Waiter:    wn,
		Notifier:  wn,
	})

	usage, err := server.CalculateUsage()
	s.Require().Equal(rtypes.Usage{}, usage)
	s.Require().Error(err)
}

func (s *S3StorageServerSuite) TestPutChunked() {
	defer leaktest.Check(s.T())()

	svc := &fakeS3{}
	chunker := &servertest.DummyChunkUtils{}
	server := &StorageServer{
		svc:     svc,
		bucket:  "test-bucket",
		prefix:  "prefix",
		chunker: chunker,
	}
	ctx := context.Background()

	resolver := func(w io.Writer) (string, string, error) {
		_, err := io.Copy(w, strings.NewReader("chunk data"))
		return "", "", err
	}

	// Error: empty address
	_, _, err := server.PutChunked(ctx, resolver, "dir", "", 1024)
	s.Require().EqualError(err, "cache only supports pre-addressed chunked put commands")

	// Error: zero size
	_, _, err = server.PutChunked(ctx, resolver, "dir", "address", 0)
	s.Require().EqualError(err, "cache only supports pre-sized chunked put commands")

	// Error from chunker
	chunker.WriteErr = errors.New("chunker write error")
	_, _, err = server.PutChunked(ctx, resolver, "dir", "address", 1024)
	s.Require().EqualError(err, "chunker write error")

	// Success
	chunker.WriteErr = nil
	d, a, err := server.PutChunked(ctx, resolver, "dir", "address", 1024)
	s.Require().NoError(err)
	s.Require().Equal("dir", d)
	s.Require().Equal("address", a)
}

func (s *S3StorageServerSuite) TestFlush() {
	server := &StorageServer{}
	server.Flush(context.Background(), "dir", "address")
}

type fakeKmsS3 struct {
	fakeS3
}

func (s *fakeKmsS3) KmsEncrypted() bool {
	return true
}

func (s *S3StorageServerSuite) TestCheckKmsEncrypted() {
	now := time.Now()
	svc := &fakeKmsS3{
		fakeS3: fakeS3{
			head: &s3.HeadObjectOutput{
				ContentLength: aws.Int64(100),
				LastModified:  aws.Time(now),
				Metadata: map[string]string{
					// The AWS SDK returns metadata keys in lower case.
					"x-amz-unencrypted-content-length": "45",
				},
			},
		},
	}
	server := &StorageServer{
		svc:    svc,
		prefix: "prefix",
	}

	ctx := context.Background()

	ok, chunked, sz, mod, err := server.Check(ctx, "dir", "address")
	s.Require().NoError(err)
	s.Require().Nil(chunked)
	s.Require().Equal(int64(45), sz)
	s.Require().Equal(now.Unix(), mod.Unix())
	s.Require().True(ok)
}

func (s *S3StorageServerSuite) TestGetKmsEncrypted() {
	output := &testReadCloser{Reader: bytes.NewBufferString("test output")}
	now := time.Now()
	svc := &fakeKmsS3{
		fakeS3: fakeS3{
			get: &s3.GetObjectOutput{
				Body:          output,
				ContentLength: aws.Int64(100),
				LastModified:  aws.Time(now),
				Metadata: map[string]string{
					// The AWS SDK returns metadata keys in lower case.
					"x-amz-unencrypted-content-length": "45",
				},
			},
		},
	}
	server := &StorageServer{
		svc:    svc,
		prefix: "prefix",
	}

	ctx := context.Background()

	rs, ch, sz, mod, ok, err := server.Get(ctx, "dir", "address")
	s.Require().NoError(err)
	s.Require().IsType(&testReadCloser{}, rs)
	s.Require().Nil(ch)
	s.Require().Equal(int64(45), sz)
	s.Require().Equal(now.Unix(), mod.Unix())
	s.Require().True(ok)
}

func (s *S3StorageServerSuite) TestPartsChunked() {
	now := time.Now()
	nowbytes, err := now.MarshalJSON()
	s.Require().NoError(err)
	info := []byte(fmt.Sprintf(`{"chunk_size":64,"file_size":3232,"num_chunks":3,"complete":true,"mod_time":%s}`, string(nowbytes)))
	output := &testReadCloser{Reader: bytes.NewBuffer(info)}

	svc := &fakeS3{
		headMap: map[string]HeadResponse{
			"prefix/dir/address/info.json": {
				head: &s3.HeadObjectOutput{
					LastModified:  aws.Time(now),
					ContentLength: aws.Int64(100),
				},
			},
		},
		getMap: map[string]GetResponse{
			"prefix/dir/address/info.json": {
				get: &s3.GetObjectOutput{
					Body: output,
				},
			},
		},
	}
	server := &StorageServer{
		svc:    svc,
		prefix: "prefix",
	}

	ctx := context.Background()

	parts, err := server.parts(ctx, "dir", "address")
	s.Require().NoError(err)
	s.Require().Len(parts, 4)
	s.Require().Equal("info.json", parts[0].Address)
	s.Require().Equal("00000001", parts[1].Address)
	s.Require().Equal("00000002", parts[2].Address)
	s.Require().Equal("00000003", parts[3].Address)
}

func (s *S3StorageServerSuite) TestPartsChunkedIncomplete() {
	now := time.Now()
	nowbytes, err := now.MarshalJSON()
	s.Require().NoError(err)
	info := []byte(fmt.Sprintf(`{"chunk_size":64,"file_size":3232,"num_chunks":3,"complete":false,"mod_time":%s}`, string(nowbytes)))
	output := &testReadCloser{Reader: bytes.NewBuffer(info)}

	svc := &fakeS3{
		headMap: map[string]HeadResponse{
			"prefix/dir/address/info.json": {
				head: &s3.HeadObjectOutput{
					LastModified:  aws.Time(now),
					ContentLength: aws.Int64(100),
				},
			},
		},
		getMap: map[string]GetResponse{
			"prefix/dir/address/info.json": {
				get: &s3.GetObjectOutput{
					Body: output,
				},
			},
		},
	}
	server := &StorageServer{
		svc:    svc,
		prefix: "prefix",
	}

	ctx := context.Background()

	_, err = server.parts(ctx, "dir", "address")
	s.Require().ErrorContains(err, "incomplete")
}

func (s *S3StorageServerSuite) TestPartsNotFound() {
	svc := &fakeS3{
		headErr: &types.NoSuchKey{},
	}
	server := &StorageServer{
		svc:    svc,
		prefix: "prefix",
	}

	ctx := context.Background()

	_, err := server.parts(ctx, "dir", "address")
	s.Require().ErrorContains(err, "does not exist")
}

func (s *S3StorageServerSuite) TestValidate() {
	ctx := context.Background()
	uploadErr := errors.New("s3 upload op failed")
	headErr := errors.New("s3 head op failed")
	deleteErr := errors.New("s3 delete op failed")

	svc := &fakeS3{}
	wn := &servertest.DummyWaiterNotifier{}
	server := NewStorageServer(StorageServerArgs{
		Bucket:    "testbucket",
		Prefix:    "prefix",
		Svc:       svc,
		ChunkSize: 4096,
		Waiter:    wn,
		Notifier:  wn,
	})

	s3Store, ok := server.(*StorageServer)
	s.Require().True(ok)

	err := s3Store.Validate(ctx)
	s.Require().NoError(err)

	svc = &fakeS3{
		uploadErr: uploadErr,
	}
	server = NewStorageServer(StorageServerArgs{
		Bucket:    "testbucket",
		Prefix:    "prefix",
		Svc:       svc,
		ChunkSize: 4096,
		Waiter:    wn,
		Notifier:  wn,
	})
	s3Store, ok = server.(*StorageServer)
	s.Require().True(ok)
	err = s3Store.Validate(ctx)
	s.ErrorIs(err, uploadErr)

	svc = &fakeS3{
		headErr: headErr,
	}
	server = NewStorageServer(StorageServerArgs{
		Bucket:    "testbucket",
		Prefix:    "prefix",
		Svc:       svc,
		ChunkSize: 4096,
		Waiter:    wn,
		Notifier:  wn,
	})
	s3Store, ok = server.(*StorageServer)
	s.Require().True(ok)
	err = s3Store.Validate(ctx)
	s.ErrorIs(err, headErr)

	svc = &fakeS3{
		headErr: deleteErr,
	}
	server = NewStorageServer(StorageServerArgs{
		Bucket:    "testbucket",
		Prefix:    "prefix",
		Svc:       svc,
		ChunkSize: 4096,
		Waiter:    wn,
		Notifier:  wn,
	})
	s3Store, ok = server.(*StorageServer)
	s.Require().True(ok)
	err = s3Store.Validate(ctx)
	s.ErrorIs(err, deleteErr)
}
