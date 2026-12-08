package postgres

// Copyright (C) 2022 by RStudio, PBC

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsstorage"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/internal"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/internal/servertest"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/types"
)

// This suite will be skipped when running tests with SQLite only. To test, use
// `just test-integration`. To run these tests only, use
// `just test-integration -v ./pkg/rsstorage/servers/postgres/... -run TestPgCacheServerSuite`
type PgCacheServerSuite struct {
	suite.Suite

	pool *pgxpool.Pool
}

func TestPgCacheServerSuite(t *testing.T) {
	suite.Run(t, &PgCacheServerSuite{})
}

func (s *PgCacheServerSuite) SetupSuite() {
	if testing.Short() {
		s.T().Skip("skipping postgres cache server tests because -short was provided")
	}
	rand.Seed(time.Now().UnixNano())
}

func (s *PgCacheServerSuite) SetupTest() {
	var err error
	dbname := strings.ToLower(internal.RandomString(16)) // databases must be lower case
	s.pool, err = EphemeralPostgresPool(dbname)
	s.Require().NoError(err)
	s.Require().NotNil(s.pool)
}

func (s *PgCacheServerSuite) TestNew() {
	wn := &servertest.DummyWaiterNotifier{}
	server := NewStorageServer(StorageServerArgs{
		ChunkSize: 100 * 1024,
		Waiter:    wn,
		Notifier:  wn,
		Class:     "test",
		Pool:      s.pool,
	})
	s.NotNil(server.(*StorageServer).chunker)
	server.(*StorageServer).chunker = nil
	s.Equal(&StorageServer{
		pool:  s.pool,
		class: "test",
	}, server)

	s.Require().Equal("pg:test", server.Dir())
	s.Require().Equal(rsstorage.StorageTypePostgres, server.Type())
}

func (s *PgCacheServerSuite) TestCheckOk() {
	ctx := context.Background()
	server := &StorageServer{
		pool: s.pool,
	}
	resolve := func(w io.Writer) (string, string, error) {
		_, err := w.Write([]byte("this is a test"))
		return "", "", err
	}

	// First, cache something
	_, _, err := server.Put(ctx, resolve, "dir", "cacheaddress")
	s.NoError(err)

	// Next, get it
	ok, chunked, sz, _, err := server.Check(ctx, "dir", "cacheaddress")
	s.NoError(err)
	s.Require().Nil(chunked)
	s.True(ok)
	s.Equal(int64(14), sz)
}

func (s *PgCacheServerSuite) TestCheckChunkedOk() {
	ctx := context.Background()
	server := &StorageServer{
		pool: s.pool,
	}
	wn := &servertest.DummyWaiterNotifier{
		Ch: make(chan bool, 1),
	}
	server.chunker = &internal.DefaultChunkUtils{
		ChunkSize: 320,
		Server:    server,
		Waiter:    wn,
		Notifier:  wn,
	}
	resolve := func(w io.Writer) (string, string, error) {
		_, err := w.Write([]byte(servertest.TestDESC))
		return "", "", err
	}

	// First, cache something
	_, _, err := server.PutChunked(ctx, resolve, "dir", "cacheaddress", uint64(len(servertest.TestDESC)))
	s.Require().NoError(err)

	// Next, get it
	ok, chunked, sz, mod, err := server.Check(ctx, "dir", "cacheaddress")
	s.Require().NoError(err)
	s.Require().NotNil(chunked)
	s.Require().True(ok)
	s.Require().Equal(int64(1953), sz)
	s.Require().False(mod.IsZero())
}

func (s *PgCacheServerSuite) TestGetOk() {
	ctx := context.Background()
	server := &StorageServer{
		pool: s.pool,
	}
	resolve := func(w io.Writer) (string, string, error) {
		_, err := w.Write([]byte("this is a test"))
		return "", "", err
	}

	// First, cache something
	_, _, err := server.Put(ctx, resolve, "dir", "cacheaddress")
	s.NoError(err)

	// Next, get it
	r, ch, sz, _, ok, err := server.Get(ctx, "dir", "cacheaddress")
	s.NoError(err)
	s.True(ok)
	s.Require().Nil(ch)
	s.Equal(int64(14), sz)

	// Check contents
	bs := bytes.NewBufferString("")
	_, err = io.Copy(bs, r)
	s.Require().NoError(err)
	s.Equal("this is a test", bs.String())
}

func (s *PgCacheServerSuite) TestGetChunkedOk() {
	ctx := context.Background()
	server := &StorageServer{
		pool: s.pool,
	}
	wn := &servertest.DummyWaiterNotifier{
		Ch: make(chan bool, 1),
	}
	server.chunker = &internal.DefaultChunkUtils{
		ChunkSize: 512,
		Server:    server,
		Waiter:    wn,
		Notifier:  wn,
	}
	resolve := func(w io.Writer) (string, string, error) {
		_, err := w.Write([]byte(servertest.TestDESC))
		return "", "", err
	}

	// First, cache something
	_, _, err := server.PutChunked(ctx, resolve, "dir", "cacheaddress", uint64(len(servertest.TestDESC)))
	s.Require().NoError(err)

	// Next, get it
	r, ch, sz, mod, ok, err := server.Get(ctx, "dir", "cacheaddress")
	s.Require().NoError(err)
	s.Require().NotNil(r)
	s.Require().True(ok)
	s.Require().False(ch.ModTime.IsZero())
	ch.ModTime = time.Time{}
	s.Require().Equal(&types.ChunksInfo{
		ChunkSize: 512,
		FileSize:  1953,
		NumChunks: 4,
		Complete:  true,
	}, ch)
	s.Require().Equal(int64(1953), sz)
	s.Require().False(mod.IsZero())

	// Check contents
	bs := bytes.NewBufferString("")
	_, err = io.Copy(bs, r)
	s.Require().NoError(err)
	s.Require().Equal(servertest.TestDESC, bs.String())

	// Close it
	s.Require().Nil(r.Close())
}

func (s *PgCacheServerSuite) TestPutResolveErr() {
	server := &StorageServer{
		pool: s.pool,
	}
	resolve := func(w io.Writer) (string, string, error) {
		return "", "", errors.New("resolver error")
	}
	_, _, err := server.Put(context.Background(), resolve, "", "cacheaddress")
	s.EqualError(err, "resolver error")
}

func (s *PgCacheServerSuite) TestPutResolveErrPreserved() {
	server := &StorageServer{
		pool: s.pool,
	}
	resolve := func(w io.Writer) (string, string, error) {
		return "", "", errors.New("resolver error")
	}
	_, _, err := server.Put(context.Background(), resolve, "", "cacheaddress")
	s.EqualError(err, "resolver error")
}

func (s *PgCacheServerSuite) TestPutOk() {
	server := &StorageServer{
		pool: s.pool,
	}
	resolve := func(w io.Writer) (string, string, error) {
		_, err := w.Write([]byte("this is a test"))
		return "", "", err
	}

	// First, cache something
	d, a, err := server.Put(context.Background(), resolve, "adir", "cacheaddress")
	s.NoError(err)
	s.Equal("adir", d)
	s.Equal("cacheaddress", a)
}

func (s *PgCacheServerSuite) TestPutDeferredAddressOk() {
	server := &StorageServer{
		pool: s.pool,
	}
	resolve := func(w io.Writer) (string, string, error) {
		_, err := w.Write([]byte("this is a test"))
		return "dir", "address", err
	}

	// First, cache something
	d, a, err := server.Put(context.Background(), resolve, "", "")
	s.NoError(err)
	s.Equal("dir", d)
	s.Equal("address", a)
}

func (s *PgCacheServerSuite) TestRemoveNonExisting() {
	server := &StorageServer{
		pool: s.pool,
	}
	err := server.Remove(context.Background(), "", "cacheaddress")
	s.NoError(err)
}

func (s *PgCacheServerSuite) TestRemoveOk() {
	server := &StorageServer{
		pool: s.pool,
	}

	resolve := func(w io.Writer) (string, string, error) {
		_, err := w.Write([]byte("this is a test"))
		return "", "", err
	}

	// First, cache something
	_, _, err := server.Put(context.Background(), resolve, "", "cacheaddress")
	s.NoError(err)

	err = server.Remove(context.Background(), "", "cacheaddress")
	s.NoError(err)
}

func (s *PgCacheServerSuite) TestRemoveChunkedOk() {
	ctx := context.Background()
	server := &StorageServer{
		pool: s.pool,
	}
	wn := &servertest.DummyWaiterNotifier{
		Ch: make(chan bool, 1),
	}
	server.chunker = &internal.DefaultChunkUtils{
		ChunkSize: 512,
		Server:    server,
		Waiter:    wn,
		Notifier:  wn,
	}
	resolve := func(w io.Writer) (string, string, error) {
		_, err := w.Write([]byte(servertest.TestDESC))
		return "", "", err
	}

	// First, cache something
	_, _, err := server.PutChunked(ctx, resolve, "some", "cacheaddress", uint64(len(servertest.TestDESC)))
	s.Require().NoError(err)

	// Item should be here
	ok, chunked, sz, mod, err := server.Check(ctx, "some", "cacheaddress")
	s.Require().NoError(err)
	s.Require().True(ok)
	s.Require().NotNil(chunked)
	s.Require().Equal(int64(1953), sz)
	s.Require().False(mod.IsZero())

	err = server.Remove(ctx, "some", "cacheaddress")
	s.Require().NoError(err)

	// Item should be gone
	ok, _, _, _, err = server.Check(ctx, "some", "cacheaddress")
	s.Require().NoError(err)
	s.Require().False(ok)
}

func put(server *StorageServer, dir, address string, t *testing.T) {
	resolve := func(w io.Writer) (string, string, error) {
		_, err := w.Write([]byte("this is a test"))
		return "", "", err
	}

	// Cache the item
	_, _, err := server.Put(context.Background(), resolve, dir, address)
	assert.NoError(t, err)
}

func (s *PgCacheServerSuite) TestEnumerate() {
	ctx := context.Background()
	server := &StorageServer{
		pool:  s.pool,
		class: "cache",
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

	// First, cache some things
	put(server, "", "cacheaddress", s.T())
	put(server, "ad1", "cacheaddress2", s.T())
	put(server, "ad1", "cacheaddress3", s.T())
	put(server, "ad2", "cacheaddress4", s.T())
	put(server, "ad2/3", "cacheaddress5", s.T())
	put(server, "ad3/4", "cacheaddress6", s.T())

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
			Dir:     "ad1",
			Address: "cacheaddress2",
		},
		{
			Dir:     "ad1",
			Address: "cacheaddress3",
		},
		{
			Dir:     "ad2/3",
			Address: "cacheaddress5",
		},
		{
			Dir:     "ad2",
			Address: "cacheaddress4",
		},
		{
			Dir:     "ad3/4",
			Address: "cacheaddress6",
		},
		{
			Dir:     "",
			Address: "cacheaddress",
		},
	}, en)
}

func (s *PgCacheServerSuite) TestCopy() {
	ctx := context.Background()
	sourceServer := &StorageServer{
		pool:  s.pool,
		class: "packages",
	}
	wn := &servertest.DummyWaiterNotifier{
		Ch: make(chan bool, 1),
	}
	sourceServer.chunker = &internal.DefaultChunkUtils{
		ChunkSize: 352,
		Server:    sourceServer,
		Waiter:    wn,
		Notifier:  wn,
	}
	destServer := &StorageServer{
		pool:  s.pool,
		class: "cran",
	}
	destServer.chunker = &internal.DefaultChunkUtils{
		ChunkSize: 352,
		Server:    destServer,
		Waiter:    wn,
		Notifier:  wn,
	}

	// Create some chunked data
	resolve := func(w io.Writer) (string, string, error) {
		buf := bytes.NewBufferString(servertest.TestDESC)
		_, err := io.Copy(w, buf)
		return "", "", err
	}
	szPut := uint64(len(servertest.TestDESC))
	_, _, err := sourceServer.PutChunked(ctx, resolve, "dir", "CHUNKED", szPut)
	s.NoError(err)
	_, _, err = sourceServer.PutChunked(ctx, resolve, "", "CHUNKED2", szPut)
	s.NoError(err)

	put(sourceServer, "ad2", "cacheaddress4", s.T())
	put(sourceServer, "ad2/3", "cacheaddress5", s.T())

	// Attempt to copy an item that does not exist
	err = sourceServer.Copy(ctx, "", "no-exist", destServer)
	s.Require().Error(err)
	s.Require().Regexp("^the PostgreSQL large object .* does not exist$", err.Error())

	// Copy
	err = sourceServer.Copy(ctx, "ad2", "cacheaddress4", destServer)
	s.Require().NoError(err)
	err = sourceServer.Copy(ctx, "ad2/3", "cacheaddress5", destServer)
	s.Require().NoError(err)
	err = sourceServer.Copy(ctx, "dir", "CHUNKED", destServer)
	s.Require().NoError(err)
	err = sourceServer.Copy(ctx, "", "CHUNKED2", destServer)
	s.Require().NoError(err)

	// Original items still exist
	en, err := sourceServer.Enumerate(ctx)
	s.Require().NoError(err)
	s.Equal([]types.StoredItem{
		{
			Dir:     "",
			Address: "CHUNKED2",
			Chunked: true,
		},
		{
			Dir:     "dir",
			Address: "CHUNKED",
			Chunked: true,
		},
		{
			Dir:     "ad2/3",
			Address: "cacheaddress5",
		},
		{
			Dir:     "ad2",
			Address: "cacheaddress4",
		},
	}, en)

	// New (copied) items exist
	en, err = destServer.Enumerate(ctx)
	s.Require().NoError(err)
	s.Equal([]types.StoredItem{
		{
			Dir:     "",
			Address: "CHUNKED2",
			Chunked: true,
		},
		{
			Dir:     "dir",
			Address: "CHUNKED",
			Chunked: true,
		},
		{
			Dir:     "ad2/3",
			Address: "cacheaddress5",
		},
		{
			Dir:     "ad2",
			Address: "cacheaddress4",
		},
	}, en)

	// Make sure we can get old item
	r, _, sz, _, ok, err := sourceServer.Get(ctx, "ad2", "cacheaddress4")
	s.NoError(err)
	s.True(ok)
	s.Equal(int64(14), sz)
	//
	// Check contents
	bs := bytes.NewBufferString("")
	_, err = io.Copy(bs, r)
	s.Require().NoError(err)
	s.Equal("this is a test", bs.String())

	// Make sure we can get new item
	r, _, sz, _, ok, err = destServer.Get(ctx, "ad2", "cacheaddress4")
	s.NoError(err)
	s.True(ok)
	s.Equal(int64(14), sz)
	//
	// Check contents
	bs = bytes.NewBufferString("")
	_, err = io.Copy(bs, r)
	s.Require().NoError(err)
	s.Equal("this is a test", bs.String())

	// Make sure we can get new chunked item
	r, _, sz, _, ok, err = destServer.Get(ctx, "dir", "CHUNKED")
	s.NoError(err)
	s.True(ok)
	s.Equal(int64(1953), sz)
	//
	// Check contents
	bs = bytes.NewBufferString("")
	_, err = io.Copy(bs, r)
	s.Require().NoError(err)
	s.Equal(servertest.TestDESC, bs.String())
}

func (s *PgCacheServerSuite) TestMove() {
	ctx := context.Background()
	sourceServer := &StorageServer{
		pool:  s.pool,
		class: "packages",
	}
	wn := &servertest.DummyWaiterNotifier{
		Ch: make(chan bool, 1),
	}
	sourceServer.chunker = &internal.DefaultChunkUtils{
		ChunkSize: 352,
		Server:    sourceServer,
		Waiter:    wn,
		Notifier:  wn,
	}
	destServer := &StorageServer{
		pool:  s.pool,
		class: "cran",
	}
	destServer.chunker = &internal.DefaultChunkUtils{
		ChunkSize: 352,
		Server:    destServer,
		Waiter:    wn,
		Notifier:  wn,
	}

	// Create some chunked data
	resolve := func(w io.Writer) (string, string, error) {
		buf := bytes.NewBufferString(servertest.TestDESC)
		_, err := io.Copy(w, buf)
		return "", "", err
	}
	szPut := uint64(len(servertest.TestDESC))
	_, _, err := sourceServer.PutChunked(ctx, resolve, "dir", "CHUNKED", szPut)
	s.NoError(err)
	_, _, err = sourceServer.PutChunked(ctx, resolve, "", "CHUNKED2", szPut)
	s.NoError(err)

	put(sourceServer, "ad2", "cacheaddress4", s.T())
	put(sourceServer, "ad2/3", "cacheaddress5", s.T())

	// Copy
	err = sourceServer.Move(ctx, "ad2", "cacheaddress4", destServer)
	s.Require().NoError(err)
	err = sourceServer.Move(ctx, "ad2/3", "cacheaddress5", destServer)
	s.Require().NoError(err)
	err = sourceServer.Move(ctx, "dir", "CHUNKED", destServer)
	s.Require().NoError(err)
	err = sourceServer.Move(ctx, "", "CHUNKED2", destServer)
	s.Require().NoError(err)

	// Original items no longer exist
	en, err := sourceServer.Enumerate(ctx)
	s.Require().NoError(err)
	s.Equal([]types.StoredItem{}, en)

	// New (copied) items exist
	en, err = destServer.Enumerate(ctx)
	s.Require().NoError(err)
	s.Equal([]types.StoredItem{
		{
			Dir:     "",
			Address: "CHUNKED2",
			Chunked: true,
		},
		{
			Dir:     "dir",
			Address: "CHUNKED",
			Chunked: true,
		},
		{
			Dir:     "ad2/3",
			Address: "cacheaddress5",
		},
		{
			Dir:     "ad2",
			Address: "cacheaddress4",
		},
	}, en)

	// Make sure we cannot get old item
	r, _, sz, _, ok, err := sourceServer.Get(ctx, "ad2", "cacheaddress4")
	s.NoError(err)
	s.False(ok)
	s.Nil(r)
	s.Equal(int64(0), sz)

	// Make sure we cannot get old item
	r, _, sz, _, ok, err = sourceServer.Get(ctx, "dir", "CHUNKED")
	s.Equal(int64(0), sz)
	s.NoError(err)
	s.False(ok)
	s.Nil(r)

	// Make sure we can get new item
	r, _, sz, _, ok, err = destServer.Get(ctx, "ad2", "cacheaddress4")
	s.NoError(err)
	s.True(ok)
	s.Equal(int64(14), sz)
	//
	// Check contents
	bs := bytes.NewBufferString("")
	_, err = io.Copy(bs, r)
	s.Require().NoError(err)
	s.Equal("this is a test", bs.String())

	// Make sure we can get new chunked item
	r, _, sz, _, ok, err = destServer.Get(ctx, "dir", "CHUNKED")
	s.NoError(err)
	s.True(ok)
	s.Equal(int64(1953), sz)
	//
	// Check contents
	bs = bytes.NewBufferString("")
	_, err = io.Copy(bs, r)
	s.Require().NoError(err)
	s.Equal(servertest.TestDESC, bs.String())
	//
	// Close it
	s.Require().Nil(r.Close())
}

func (s *PgCacheServerSuite) TestLocate() {
	server := &StorageServer{
		class: "storage-class",
	}
	s.Equal("storage-class/dir/address", server.Locate("dir", "address"))
	s.Equal("storage-class/address", server.Locate("", "address"))
}

func (s *PgCacheServerSuite) TestUsage() {
	wn := &servertest.DummyWaiterNotifier{}
	server := NewStorageServer(StorageServerArgs{
		ChunkSize: 100 * 1024,
		Waiter:    wn,
		Notifier:  wn,
		Class:     "testclass",
	})

	s.Require().Equal("pg:testclass", server.Dir())
	s.Require().Equal(rsstorage.StorageTypePostgres, server.Type())
	usage, err := server.CalculateUsage()
	s.Require().Equal(types.Usage{}, usage)
	s.Require().Error(err)
}

func create(dbname string) (err error) {
	if dbname != "postgres" {
		connectionString := fmt.Sprintf("postgres://admin:password@postgres/%s?sslmode=disable", "postgres")

		var conn *pgx.Conn
		ctx := context.Background()
		conn, err = pgx.Connect(ctx, connectionString)
		if err != nil {
			return
		}
		defer conn.Close(ctx)

		_, err = conn.Exec(ctx, fmt.Sprintf("CREATE DATABASE %s", dbname))
	}
	return
}

func EphemeralPostgresPool(dbname string) (pool *pgxpool.Pool, err error) {
	err = create(dbname)
	if err != nil {
		return
	}

	connectionString := fmt.Sprintf("postgres://admin:password@postgres/%s?sslmode=disable", dbname)
	config, err := pgxpool.ParseConfig(connectionString)
	if err != nil {
		return
	}

	config.MaxConns = int32(10)

	pool, err = pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		return
	}

	sql := "" +
		"CREATE TABLE large_objects ( " +
		"	oid INTEGER PRIMARY KEY, " +
		"	address TEXT UNIQUE NOT NULL " +
		");"
	_, err = pool.Exec(context.Background(), sql)

	return
}
