package integrationtest

// Copyright (C) 2022 by RStudio, PBC

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/fortytw2/leaktest"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsstorage"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/internal"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/internal/servertest"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/servers/file"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/servers/postgres"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/servers/s3server"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/types"
)

type ChunksIntegrationSuite struct {
	suite.Suite

	pool          *pgxpool.Pool
	tempdirhelper servertest.TempDirHelper
}

func TestChunksIntegrationSuite(t *testing.T) {
	suite.Run(t, &ChunksIntegrationSuite{})
}

func (s *ChunksIntegrationSuite) SetupTest() {
	var err error
	dbname := strings.ToLower(internal.RandomString(16)) // databases must be lower case
	if !testing.Short() {
		s.pool, err = EphemeralPostgresPool(dbname)
		s.Require().NoError(err)
	}

	s.Require().Nil(s.tempdirhelper.SetUp())
}

func (s *ChunksIntegrationSuite) TearDownTest() {
	s.Require().Nil(s.tempdirhelper.TearDown())
}

// Creates a set of servers that cover all our supported storage subsystems.
// In the tests, we'll typically create two server sets, one set as a source
// set and another set as a destination set.
func (s *ChunksIntegrationSuite) NewServerSet(class, prefix string) map[string]rsstorage.StorageServer {
	baseEndpoint := "http://minio:9000"
	s3Svc, err := s3server.NewS3Wrapper(s3.New(
		s3.Options{
			Region:          "us-east-1",
			BaseEndpoint:    &baseEndpoint,
			UsePathStyle:    true,
			EndpointOptions: s3.EndpointResolverOptions{DisableHTTPS: true},
			Credentials:     credentials.NewStaticCredentialsProvider("minio", "miniokey", ""),
		},
	))
	s.Require().NoError(err)
	s.Require().NotNil(s3Svc)

	// Create S3 bucket
	if !testing.Short() {
		createTestBucket(s.T(), s3Svc, class)
	}

	// Prep store
	cstore := &dummyStore{
		pool: s.pool,
	}

	// Prep directory for file storage
	dir, err := os.MkdirTemp(s.tempdirhelper.Dir(), "")
	s.Require().NoError(err)

	wn := &servertest.DummyWaiterNotifier{
		Ch: make(chan bool, 1),
	}
	pgServer := postgres.NewStorageServer(postgres.StorageServerArgs{
		ChunkSize: 100 * 1024,
		Waiter:    wn,
		Notifier:  wn,
		Class:     class,
		Pool:      s.pool,
	})
	s3Server := s3server.NewStorageServer(s3server.StorageServerArgs{
		Bucket:    class,
		Svc:       s3Svc,
		ChunkSize: 100 * 1024,
		Waiter:    wn,
		Notifier:  wn,
	})
	fileServer := file.NewStorageServer(file.StorageServerArgs{
		Dir:          dir,
		ChunkSize:    100 * 1024,
		Waiter:       wn,
		Notifier:     wn,
		Class:        "chunks",
		CacheTimeout: time.Minute,
		WalkTimeout:  time.Minute,
	})

	return map[string]rsstorage.StorageServer{
		"file": rsstorage.NewMetadataStorageServer(rsstorage.MetadataStorageServerArgs{
			Name:   "file",
			Server: fileServer,
			Store:  cstore,
		}),
		"s3": rsstorage.NewMetadataStorageServer(rsstorage.MetadataStorageServerArgs{
			Name:   "s3",
			Server: s3Server,
			Store:  cstore,
		}),
		"postgres": rsstorage.NewMetadataStorageServer(rsstorage.MetadataStorageServerArgs{
			Name:   "pg",
			Server: pgServer,
			Store:  cstore,
		}),
	}
}

// This test will only validate File storage when used without Postgres and MinIO. To test
// all services, use `just test-integration`. To run these tests only, use:
// `just test-integration -v ./pkg/rsstorage/internal/integration_test/... -run TestChunksIntegrationSuite`
func (s *ChunksIntegrationSuite) TestWriteChunked() {
	serverSet := s.NewServerSet("chunks", "")
	for key, server := range serverSet {
		if testing.Short() && key != "file" {
			slog.Info("skipping chunks integration tests because -short was provided", "server", key)
		} else {
			slog.Info("testing chunks integration tests", "server", key)
			s.check(server)
		}
	}
}

func (s *ChunksIntegrationSuite) check(chunkServer rsstorage.StorageServer) {
	ctx := context.Background()
	wn := &servertest.DummyWaiterNotifier{
		Ch: make(chan bool, 1),
	}

	cw := &internal.DefaultChunkUtils{
		ChunkSize: 5,
		Server:    chunkServer,
		Waiter:    wn,
		Notifier:  wn,
	}

	// Write some dummy data first to make sure it gets cleaned up
	zeros := strings.Repeat("0", 1000)
	sz := uint64(len(zeros))
	resolveJunk := func(writer io.Writer) (dir, address string, err error) {
		b := bytes.NewBufferString(zeros)
		_, err = io.Copy(writer, b)
		return
	}
	err := cw.WriteChunked(ctx, "0a", "test-chunk", sz, resolveJunk)
	s.Require().NoError(err)

	sz = uint64(len(servertest.TestDESC))

	resolve := func(writer io.Writer) (dir, address string, err error) {
		b := bytes.NewBufferString(servertest.TestDESC)
		_, err = io.Copy(writer, b)
		return
	}

	err = cw.WriteChunked(ctx, "0a", "test-chunk", sz, resolve)
	s.Require().NoError(err)

	// Look for expected files in output directory
	items, err := chunkServer.Enumerate(ctx)
	s.Require().NoError(err)
	s.Require().Equal([]types.StoredItem{
		{
			Dir:     "0a",
			Address: "test-chunk",
			Chunked: true,
		},
	}, items)

	// Verify info.json
	infoFile, _, _, _, ok, err := chunkServer.Get(ctx, "0a/test-chunk", "info.json")
	s.Require().NoError(err)
	s.Require().True(ok)
	info := types.ChunksInfo{}
	dec := json.NewDecoder(infoFile)
	err = dec.Decode(&info)
	s.Require().NoError(err)
	s.True(time.Now().Sub(info.ModTime).Minutes() < 2)
	info.ModTime = time.Time{}
	s.Require().Equal(types.ChunksInfo{
		ChunkSize: 5,
		NumChunks: 391,
		FileSize:  1953,
		Complete:  true,
	}, info)

	// Read chunks and assemble them...
	r, _, size, mod, err := cw.ReadChunked(ctx, "0a", "test-chunk")
	s.Require().NoError(err)
	s.Require().Equal(int64(1953), size)
	s.Require().False(mod.IsZero())
	defer r.Close()

	// ...while copying to buffer
	b := &bytes.Buffer{}
	n, err := io.Copy(b, r)
	s.Require().NoError(err)
	s.Require().Equal(int64(1953), n)

	// Check SHA of assembled chunks
	sha := sha256.New()
	_, err = sha.Write(b.Bytes())
	s.Require().NoError(err)
	assembledChecksum := hex.EncodeToString(sha.Sum(nil))
	s.Require().Equal("b62eee53e57da53802a706f1ede904e0051675c981f9df5974b913bd76b1e8f8", assembledChecksum)
}

type ChunksPartialReadSuite struct {
	suite.Suite

	tempdirhelper servertest.TempDirHelper
}

func TestChunksPartialReadSuite(t *testing.T) {
	suite.Run(t, &ChunksPartialReadSuite{})
}

func (s *ChunksPartialReadSuite) SetupSuite() {
	s.Require().Nil(s.tempdirhelper.SetUp())
}

func (s *ChunksPartialReadSuite) TearDownSuite() {
	s.Require().Nil(s.tempdirhelper.TearDown())
}

func (s *ChunksPartialReadSuite) TestReadPartialOk() {
	ctx := context.Background()
	slog.Info("Starting test", "name", s.T().Name())
	defer leaktest.Check(s.T())()

	sz := uint64(len(servertest.TestDESC))
	b := bytes.NewBufferString(servertest.TestDESC)
	chunkSize := uint64(5)

	wn := &servertest.DummyWaiterNotifier{
		Ch: make(chan bool, 1),
	}

	// Prep directory for file storage
	dir, err := os.MkdirTemp(s.tempdirhelper.Dir(), "")
	s.Require().NoError(err)

	fileServer := file.NewStorageServer(file.StorageServerArgs{
		Dir:          dir,
		ChunkSize:    100 * 1024,
		Waiter:       wn,
		Notifier:     wn,
		Class:        "chunks",
		CacheTimeout: time.Minute,
		WalkTimeout:  time.Minute,
	})

	cw := &internal.DefaultChunkUtils{
		ChunkSize:   chunkSize,
		Server:      fileServer,
		Waiter:      wn,
		Notifier:    wn,
		PollTimeout: rsstorage.DefaultChunkPollTimeout,
		MaxAttempts: rsstorage.DefaultMaxChunkAttempts,
	}

	// Slowly write to pipe
	pR, pW := io.Pipe()
	readStart := make(chan struct{})
	go func() {
		defer pW.Close()
		var index int
		for {
			_, err := io.CopyN(pW, b, int64(cw.ChunkSize))
			if err == io.EOF {
				return
			}
			if !s.NoError(err) {
				return
			}
			index++

			// After 100 chunks have been written, notify to start reading
			if index == 100 {
				close(readStart)
			}

			// On the last chunk, wait longer than usual
			if index == 390 {
				time.Sleep(time.Millisecond * 500)
			}
		}
	}()

	// Slowly resolve. Bytes will be copied to the pipe reader (pR) every ~10ms.
	resolve := func(writer io.Writer) (dir, address string, err error) {
		defer pR.Close()
		n, err := io.Copy(writer, pR)
		slog.Info("Done resolving", "bytes", n)
		return
	}

	// Start writing using the slow resolver. The test waits for WriteChunked
	// before it ends, so that the goroutine does not outlive the test.
	writeDone := make(chan struct{})
	go func() {
		defer close(writeDone)
		err := cw.WriteChunked(ctx, "0a", "test-chunk", sz, resolve)
		s.NoError(err)
		slog.Info("Done with WriteChunked")
	}()
	defer func() {
		<-writeDone
	}()

	// Wait for 100 chunks to be written
	<-readStart
	slog.Info("Starting ReadChunked after writing 100 chunks")

	// Read chunks and assemble them...
	r, _, size, mod, err := cw.ReadChunked(ctx, "0a", "test-chunk")
	s.Require().NoError(err)
	s.Require().Equal(int64(1953), size)
	s.Require().False(mod.IsZero())
	defer r.Close()

	// ...while copying to buffer
	bOut := &bytes.Buffer{}
	n, err := io.Copy(bOut, r)
	s.Require().NoError(err)
	s.Require().Equal(int64(1953), n)

	// Check SHA of assembled chunks
	sha := sha256.New()
	_, err = sha.Write(bOut.Bytes())
	s.Require().NoError(err)
	assembledChecksum := hex.EncodeToString(sha.Sum(nil))
	s.Require().Equal("b62eee53e57da53802a706f1ede904e0051675c981f9df5974b913bd76b1e8f8", assembledChecksum)
}

func (s *ChunksPartialReadSuite) TestReadPartialTimeout() {
	ctx := context.Background()
	defer leaktest.Check(s.T())()

	sz := uint64(len(servertest.TestDESC))
	b := bytes.NewBufferString(servertest.TestDESC)
	chunkSize := uint64(5)

	// Prep directory for file storage
	dir, err := os.MkdirTemp(s.tempdirhelper.Dir(), "")
	s.Require().NoError(err)

	wn := &servertest.DummyWaiterNotifier{
		Ch: make(chan bool, 1),
	}

	fileServer := file.NewStorageServer(file.StorageServerArgs{
		Dir:          dir,
		ChunkSize:    100 * 1024,
		Waiter:       wn,
		Notifier:     wn,
		Class:        "chunks",
		CacheTimeout: time.Minute,
		WalkTimeout:  time.Minute,
	})

	cw := &internal.DefaultChunkUtils{
		ChunkSize:   chunkSize,
		Server:      fileServer,
		PollTimeout: time.Millisecond * 100,
		MaxAttempts: 10,
		Waiter:      wn,
		Notifier:    wn,
	}

	// The writer hangs until the test ends. Then the writer and WriteChunked
	// finish, and the test waits for WriteChunked, so that nothing leaks.
	release := make(chan struct{})
	writeDone := make(chan struct{})
	defer func() {
		close(release)
		<-writeDone
	}()

	// Slowly write to pipe
	pR, pW := io.Pipe()
	readStart := make(chan struct{})
	go func() {
		defer pW.Close()
		var index int
		for {
			_, err := io.CopyN(pW, b, int64(cw.ChunkSize))
			if err == io.EOF {
				return
			}
			if !s.NoError(err) {
				return
			}
			index++

			// After 100 chunks have been written, notify to start reading
			if index == 100 {
				close(readStart)
			}

			// On chunk 105, hang until the test ends to simulate a timeout
			if index == 105 {
				slog.Info("Hanging until the test ends to simulate timeout")
				select {
				case <-release:
				case <-time.After(time.Minute):
				}
			}
		}
	}()

	// Slowly resolve. Bytes will be copied to the pipe reader (pR) every ~10ms.
	resolve := func(writer io.Writer) (dir, address string, err error) {
		defer pR.Close()
		n, err := io.Copy(writer, pR)
		slog.Info("Done resolving", "bytes", n)
		return
	}

	// Start writing using the slow resolver
	go func() {
		defer close(writeDone)
		err := cw.WriteChunked(ctx, "0a", "test-chunk", sz, resolve)
		s.NoError(err)
		slog.Info("Done with WriteChunked")
	}()

	// Wait for 100 chunks to be written
	<-readStart
	slog.Info("Starting ReadChunked after writing 100 chunks")

	// Read chunks and assemble them...
	r, _, size, mod, err := cw.ReadChunked(ctx, "0a", "test-chunk")
	s.Require().NoError(err)
	s.Require().Equal(int64(1953), size)
	s.Require().False(mod.IsZero())
	defer r.Close()

	// ...while copying to buffer, the operation will fail
	bOut := &bytes.Buffer{}
	_, err = io.Copy(bOut, r)
	s.Require().Equal(rsstorage.ErrNoChunk, err)
}
