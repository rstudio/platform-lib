package integrationtest

// Copyright (C) 2022 by RStudio, PBC

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3Types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	transport "github.com/aws/smithy-go/endpoints"
	"github.com/fortytw2/leaktest"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsstorage"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/internal"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/internal/servertest"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/servers/file"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/servers/postgres"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/servers/s3server"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/types"
)

type Resolver struct {
	URL *url.URL
}

func (r *Resolver) ResolveEndpoint(ctx context.Context, params s3.EndpointParameters) (transport.Endpoint, error) {
	u := *r.URL
	u.Path += "/" + *params.Bucket
	return transport.Endpoint{URI: u}, nil
}

// This suite will be skipped when running tests with SQLite only. To test, use
// `just test-integration`. To run these tests only, use:
// `just test-integration -v ./pkg/rsstorage/internal/integration_test/... -run TestStorageIntegrationSuite`
type StorageIntegrationSuite struct {
	suite.Suite

	pool          *pgxpool.Pool
	tempdirhelper servertest.TempDirHelper
}

func TestStorageIntegrationSuite(t *testing.T) {
	suite.Run(t, &StorageIntegrationSuite{})
}

type dummyStore struct {
	pool *pgxpool.Pool
}

func (d *dummyStore) CacheObjectEnsureExists(cacheName, key string) error {
	return nil
}

func (d *dummyStore) CacheObjectMarkUse(cacheName, key string, accessTime time.Time) error {
	return nil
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
		defer func(conn *pgx.Conn, ctx context.Context) {
			closeErr := conn.Close(ctx)
			if closeErr != nil {
				err = errors.Join(err, closeErr)
			}
		}(conn, ctx)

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

// createTestBucket creates an S3 bucket for one test and removes it when the
// test ends. If a bucket with the same name is left from an earlier run, it
// is emptied, so that the tests can run again against the same server.
func createTestBucket(t *testing.T, svc s3server.S3Wrapper, bucket string) {
	t.Helper()
	ctx := context.Background()
	_, err := svc.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	var owned *s3Types.BucketAlreadyOwnedByYou
	if errors.As(err, &owned) {
		err = nil
	}
	require.NoError(t, err)
	// MinIO returns BucketAlreadyOwnedByYou for a bucket that exists. AWS
	// in us-east-1 returns success. Thus empty the bucket in all cases.
	emptyTestBucket(t, svc, bucket)

	t.Cleanup(func() {
		emptyTestBucket(t, svc, bucket)
		_, deleteErr := svc.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(bucket)})
		assert.NoError(t, deleteErr)
	})
}

// emptyTestBucket removes all objects from a bucket. S3 does not remove a
// bucket that has objects. The ListObjects method of the wrapper reads all
// pages, so this function also removes more than 1,000 objects.
func emptyTestBucket(t *testing.T, svc s3server.S3Wrapper, bucket string) {
	t.Helper()
	ctx := context.Background()
	resp, err := svc.ListObjects(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	for _, obj := range resp.Contents {
		_, err = svc.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: obj.Key})
		require.NoError(t, err)
	}
}

func (s *StorageIntegrationSuite) SetupSuite() {
	if testing.Short() {
		s.T().Skip("skipping integration tests because -short was provided")
	}
}

func (s *StorageIntegrationSuite) SetupTest() {
	var err error
	dbname := strings.ToLower(internal.RandomString(16)) // databases must be lower case
	s.pool, err = EphemeralPostgresPool(dbname)
	s.Require().NoError(err)

	s.Require().Nil(s.tempdirhelper.SetUp())
}

func (s *StorageIntegrationSuite) TearDownTest() {
	s.Require().Nil(s.tempdirhelper.TearDown())
}

// Creates a set of servers that cover all our supported storage subsystems.
// In the tests, we'll typically create two server sets, one set as a source
// set and another set as a destination set.
func (s *StorageIntegrationSuite) NewServerSet(class, prefix string) map[string]rsstorage.StorageServer {

	endpointURL, _ := url.Parse("http://minio:9000")

	s3Svc, err := s3server.NewS3Wrapper(s3.New(
		s3.Options{
			Region:             "us-east-1",
			EndpointOptions:    s3.EndpointResolverOptions{DisableHTTPS: true},
			EndpointResolverV2: &Resolver{URL: endpointURL},
			UsePathStyle:       true,
			Credentials:        credentials.NewStaticCredentialsProvider("minio", "miniokey", ""),
			// For debugging, uncomment the following two lines to view the actual requests made by the AWS Go SDK.
			// These options add a lot of noise to the tests outputs, so they are disabled by default.
			//ClientLogMode:      aws.LogRequestWithBody | aws.LogResponseWithBody,
			//Logger: logging.NewStandardLogger(os.Stdout),
		},
	))
	s.Require().NoError(err)

	// Create S3 bucket
	createTestBucket(s.T(), s3Svc, class)

	s.Require().NotNil(s.pool)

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
		Class:        class,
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

// The string that will be used to populate each stored asset.
const testAssetData = "this is a test for the server of class %s"

func (s *StorageIntegrationSuite) PopulateServerSet(set map[string]rsstorage.StorageServer) {
	ctx := context.Background()
	resolver := func(class string) types.Resolver {
		return func(w io.Writer) (string, string, error) {
			_, err := w.Write([]byte(fmt.Sprintf(testAssetData, class)))
			return "", "", err
		}
	}

	// Create some chunked data
	szPut := uint64(len(servertest.TestDESC))
	resolverChunked := func(class string) types.Resolver {
		return func(w io.Writer) (string, string, error) {
			buf := bytes.NewBufferString(servertest.TestDESC)
			_, err := io.Copy(w, buf)
			return "", "", err
		}
	}

	// Populate each server in the set with a set of assets. The set of assets on each server
	// is equal in length to the number of servers in the set so we can test transferring
	// assets to all the other server types.
	for class, server := range set {
		for assetClass := range set {
			_, _, err := server.Put(ctx, resolver(class), "", fmt.Sprintf("%s--%s", class, assetClass))
			s.Require().NoError(err)
			_, _, err = server.Put(ctx, resolver(class), "dir", fmt.Sprintf("%s--%s", class, assetClass))
			s.Require().NoError(err)
			_, _, err = server.PutChunked(ctx, resolverChunked(class), "chunked", fmt.Sprintf("%s--%s", class, assetClass), szPut)
			s.NoError(err)
		}
	}
}

// Verifies that a given asset exists
func (s *StorageIntegrationSuite) CheckFile(server rsstorage.StorageServer, test string, dir string, address string, classSource string, class string, sz int64, chunked bool) {
	slog.Info("Verifying existence", "test", test, "address", address, "server", class, "dir", dir)

	// Next, get it
	r, ch, gotSz, _, ok, err := server.Get(context.Background(), dir, address)
	s.NoError(err)
	s.True(ok)
	s.Equal(sz, gotSz, "size of %s/%s on server %s", dir, address, class)
	if chunked {
		s.NotNil(ch)
	} else {
		s.Nil(ch)
	}

	// Check contents
	bs := &bytes.Buffer{}
	_, err = io.Copy(bs, r)
	s.Require().NoError(err)
	if chunked {
		s.Equal(servertest.TestDESC, bs.String())
	} else {
		s.Equal(fmt.Sprintf(testAssetData, classSource), bs.String())
	}

	// Close it
	s.Require().Nil(r.Close())
}

// Verifies that a given asset does not exist
func (s *StorageIntegrationSuite) CheckFileGone(server rsstorage.StorageServer, test, dir, address, classSource string) {
	slog.Info("Verifying removal", "test", test, "address", address, "server", classSource, "dir", dir)

	ok, _, _, _, err := server.Check(context.Background(), "", address)
	s.NoError(err)
	s.False(ok)
}

// TestEnumeratePrefix exercises prefix-scoped enumeration against every real
// backend -- Postgres, MinIO and the filesystem -- rather than against fakes.
//
// Two things here are only testable at this level. The Postgres implementation
// pushes the prefix into a LIKE query, so its SQL and its escaping of LIKE
// metacharacters ("_" appears in every key below) never execute in a unit test.
// And NewServerSet wraps each backend in a MetadataStorageServer, so this also
// proves the decorator forwards the interface: embedding the StorageServer
// interface does not promote EnumeratePrefix, so without explicit forwarding the
// type assertion below fails and every caller silently loses prefix scoping.
func (s *StorageIntegrationSuite) TestEnumeratePrefix() {
	ctx := context.Background()
	servers := s.NewServerSet("prefix-enum", "")

	for class, server := range servers {
		slog.Info("Verify prefix enumeration", "server", class)

		put := func(dir, address string) {
			_, _, err := server.Put(ctx, func(w io.Writer) (string, string, error) {
				_, writeErr := w.Write([]byte("data"))
				return dir, address, writeErr
			}, dir, address)
			s.Require().NoError(err)
		}

		put("", "GIT_1_2_3.gob")
		put("", "GIT_44_55_66.gob")
		put("", "27_GIT_1_2_3.gob")
		put("", "PACKAGES")
		put("nested", "GIT_7_8_9.gob")

		prefixEnumerator, ok := server.(rsstorage.PrefixEnumerator)
		s.Require().True(ok, "%s server does not implement PrefixEnumerator; a wrapped server needs explicit forwarding", class)

		items, err := prefixEnumerator.EnumeratePrefix(ctx, "GIT_")
		s.Require().NoError(err)

		keys := make([]string, 0, len(items))
		for _, item := range items {
			keys = append(keys, rsstorage.ItemKey(item.Dir, item.Address))
		}
		sort.Strings(keys)
		// Only the root-level GIT_ keys. Not the version-prefixed one, not
		// PACKAGES, and not nested/GIT_7_8_9.gob, whose key starts with "nested".
		s.Equal([]string{"GIT_1_2_3.gob", "GIT_44_55_66.gob"}, keys, "server %s", class)

		// A prefix that reaches into a directory.
		items, err = prefixEnumerator.EnumeratePrefix(ctx, "nested/GIT_")
		s.Require().NoError(err)
		s.Require().Len(items, 1, "server %s", class)
		s.Equal("nested", items[0].Dir, "server %s", class)
		s.Equal("GIT_7_8_9.gob", items[0].Address, "server %s", class)

		// What comes out can go straight back in. On S3 this is the difference
		// between EnumeratePrefix and Enumerate: Enumerate leaves the bucket
		// prefix on Dir, and Remove joins it again, so a Remove built from its
		// output addresses prefix/prefix/... and silently does nothing.
		err = prefixEnumerator.(rsstorage.StorageServer).Remove(ctx, items[0].Dir, items[0].Address)
		s.Require().NoError(err, "server %s", class)

		items, err = prefixEnumerator.EnumeratePrefix(ctx, "nested/GIT_")
		s.Require().NoError(err)
		s.Len(items, 0, "%s: Remove reported success but the object survived", class)

		// An unmatched prefix is empty, not an error.
		items, err = prefixEnumerator.EnumeratePrefix(ctx, "NOPE_")
		s.Require().NoError(err)
		s.Len(items, 0, "server %s", class)
	}
}

func (s *StorageIntegrationSuite) TestMoving() {
	ctx := context.Background()
	sources := s.NewServerSet("source-move", "")
	dests := s.NewServerSet("dest-move", "destination")

	s.PopulateServerSet(sources)

	// Move files
	for classSource, source := range sources {
		for classDest, dest := range dests {
			// replaced '->' with '--' because '>' isn't safe for S3 paths
			err := source.Move(ctx, "", fmt.Sprintf("%s--%s", classSource, classDest), dest)
			s.Require().NoError(err)
			err = source.Move(ctx, "dir", fmt.Sprintf("%s--%s", classSource, classDest), dest)
			s.Require().NoError(err)
			err = source.Move(ctx, "chunked", fmt.Sprintf("%s--%s", classSource, classDest), dest)
			s.Require().NoError(err)
		}
	}

	// Verify
	for classSource := range sources {
		slog.Info("Verify that files were successfully moved to each destination server", "source", classSource)
		for classDest, dest := range dests {
			// Files exist on destination
			s.CheckFile(dest, "Move-Dst", "", fmt.Sprintf("%s--%s", classSource, classDest), classSource, classDest, int64(len(testAssetData)+len(classSource)-2), false)
			s.CheckFile(dest, "Move-Dst", "dir", fmt.Sprintf("%s--%s", classSource, classDest), classSource, classDest, int64(len(testAssetData)+len(classSource)-2), false)
			s.CheckFile(dest, "Move-Dst", "chunked", fmt.Sprintf("%s--%s", classSource, classDest), classSource, classDest, 1953, true)
		}
	}

	// Verify that files do not exist on source
	for classSource, source := range sources {
		slog.Info("Verify that moved files were deleted from the server", "source", classSource)
		for classDest := range dests {
			s.CheckFileGone(source, "MoveSrc", "", fmt.Sprintf("%s--%s", classSource, classDest), classSource)
			s.CheckFileGone(source, "MoveSrc", "dir", fmt.Sprintf("%s--%s", classSource, classDest), classSource)
			s.CheckFileGone(source, "MoveSrc", "chunked", fmt.Sprintf("%s--%s", classSource, classDest), classSource)
		}
	}
}

func (s *StorageIntegrationSuite) TestCopying() {
	ctx := context.Background()
	sources := s.NewServerSet("source-copy", "")
	dests := s.NewServerSet("dest-copy", "destination")

	s.PopulateServerSet(sources)

	// Copy files
	for classSource, source := range sources {
		for classDest, dest := range dests {
			err := source.Copy(ctx, "", fmt.Sprintf("%s--%s", classSource, classDest), dest)
			s.Require().NoError(err)
			err = source.Copy(ctx, "dir", fmt.Sprintf("%s--%s", classSource, classDest), dest)
			s.Require().NoError(err)
			err = source.Copy(ctx, "chunked", fmt.Sprintf("%s--%s", classSource, classDest), dest)
			s.Require().NoError(err)
		}
	}

	// Verify files have been copied to destination
	for classSource := range sources {
		slog.Info("Verify that files were successfully copied to each destination server", "source", classSource)
		for classDest, dest := range dests {
			// Files exist on destination
			s.CheckFile(dest, "Copy-Dst", "", fmt.Sprintf("%s--%s", classSource, classDest), classSource, classDest, int64(len(testAssetData)+len(classSource)-2), false)
			s.CheckFile(dest, "Copy-Dst", "dir", fmt.Sprintf("%s--%s", classSource, classDest), classSource, classDest, int64(len(testAssetData)+len(classSource)-2), false)
			s.CheckFile(dest, "Copy-Dst", "chunked", fmt.Sprintf("%s--%s", classSource, classDest), classSource, classDest, 1953, true)
		}
	}

	// Verify files are still on source
	for classSource, source := range sources {
		slog.Info("Verify that original files still remain on the server", "source", classSource)
		for classDest := range dests {
			// Files still exist on source
			s.CheckFile(source, "Copy-Src", "", fmt.Sprintf("%s--%s", classSource, classDest), classSource, classSource, int64(len(testAssetData)+len(classSource)-2), false)
			s.CheckFile(source, "Copy-Src", "dir", fmt.Sprintf("%s--%s", classSource, classDest), classSource, classSource, int64(len(testAssetData)+len(classSource)-2), false)
			s.CheckFile(source, "Copy-Src", "chunked", fmt.Sprintf("%s--%s", classSource, classDest), classSource, classSource, 1953, true)
		}
	}

	// Test Enumeration
	for classSource, source := range sources {
		slog.Info("Verify enumeration on the source server", "source", classSource)
		items, err := source.Enumerate(ctx)
		s.Require().NoError(err)
		// Each source should have three files for each destination
		s.Require().Len(items, len(dests)*3)
	}
	for classDest, dest := range dests {
		slog.Info("Verify enumeration on the destination server", "dest", classDest)
		items, err := dest.Enumerate(ctx)
		s.Require().NoError(err)
		// Each destination should have three files from each source
		s.Require().Len(items, len(sources)*3)
	}

	// Test Removal
	for classSource, source := range sources {
		slog.Info("Verify forced removal of assets on the source server", "source", classSource)
		for classDest := range dests {
			err := source.Remove(ctx, "", fmt.Sprintf("%s--%s", classSource, classDest))
			s.Require().NoError(err)
			err = source.Remove(ctx, "dir", fmt.Sprintf("%s--%s", classSource, classDest))
			s.Require().NoError(err)
			err = source.Remove(ctx, "chunked", fmt.Sprintf("%s--%s", classSource, classDest))
			s.Require().NoError(err)
		}
		items, err := source.Enumerate(ctx)
		s.Require().NoError(err)
		// Each source now have zero assets
		s.Require().Len(items, 0)
	}
}

// Ensures that files are cleaned up, and we don't end up with zero-length files after
// resolver failures.
//
// Run with (against local MinIO instance):
//
//	`just test-integration -v ./pkg/rsstorage/internal/integration_test/... -run TestS3IntegrationSuite`
//
// To run against your own AWS S3 bucket:
//
//	First, customize the variables in the test below as noted. Then, run:
//	  `DEF_TEST_ARGS="-v" just test ./pkg/rsstorage/internal/integration_test/... -run TestS3IntegrationSuite`
type S3IntegrationSuite struct {
	suite.Suite
}

func TestS3IntegrationSuite(t *testing.T) {
	suite.Run(t, &S3IntegrationSuite{})
}

func (s *S3IntegrationSuite) SetupSuite() {
	if testing.Short() {
		s.T().Skip("skipping s3 integration tests because -short was provided")
	}
}

var minioEndpoint = "http://minio:9000"

// Use this variable for customizing the AWS endpoint for debugging
// var awsEndpoint = ""

func (s *S3IntegrationSuite) TestPopulateServerSetHang() {
	ctx := context.Background()
	defer leaktest.Check(s.T())()

	// Customize these as needed for your environment
	// endpoint := awsEndpoint // AWS
	endpoint := minioEndpoint // MinIO
	bucket := "rsstorage-minio-test"
	region := "us-east-1"

	// Try to use correct settings
	disableSSL := false
	forcePathStyle := false
	if endpoint == minioEndpoint {
		disableSSL = true
		forcePathStyle = true
	}

	s3Svc, err := s3server.NewS3Wrapper(s3.New(
		s3.Options{
			Region:          region,
			BaseEndpoint:    &endpoint,
			EndpointOptions: s3.EndpointResolverOptions{DisableHTTPS: disableSSL},
			UsePathStyle:    forcePathStyle,
			Credentials:     credentials.NewStaticCredentialsProvider("minio", "miniokey", ""),
			// For debugging, uncomment the following two lines to view the actual requests made by the AWS Go SDK.
			// These options add a lot of noise to the tests outputs, so they are disabled by default.
			//ClientLogMode:   aws.LogRequestWithBody | aws.LogResponseWithBody,
			//Logger:          logging.NewStandardLogger(os.Stdout),
		},
	))
	s.Require().NoError(err)
	s.Require().NotNil(s3Svc)

	// Create S3 bucket if using local MinIO Server
	if endpoint == minioEndpoint {
		_, err = s3Svc.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
		// Ignore errors if the bucket already exists.
		if err != nil {
			var bae *s3Types.BucketAlreadyExists
			var bao *s3Types.BucketAlreadyOwnedByYou
			if errors.As(err, &bae) || errors.As(err, &bao) {
				err = nil
			}
		}
		s.Require().NoError(err)
		defer func() {
			_, deleteErr := s3Svc.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(bucket)})
			s.Require().NoError(deleteErr)
		}()
	}

	wn := &servertest.DummyWaiterNotifier{
		Ch: make(chan bool, 1),
	}
	s3Server := s3server.NewStorageServer(s3server.StorageServerArgs{
		Bucket:    bucket,
		Prefix:    "integration-test",
		Svc:       s3Svc,
		ChunkSize: 100 * 1024,
		Waiter:    wn,
		Notifier:  wn,
	})

	// This channel gets notified/closed after we start writing some data to the writer,
	// but before the write fails.
	writing := make(chan struct{})

	// This channel gets notified/closed when we're ready for the resolve function to fail.
	end := make(chan struct{})

	resolver := func(class string) types.Resolver {
		return func(w io.Writer) (string, string, error) {
			// Start writing some data to the resolver's writer
			// w.Write([]byte(fmt.Sprintf(testAssetData, class)))
			gzw := gzip.NewWriter(w)

			slog.Info("resolver: wrote some data, instructing test to continue, but waiting for instruction to err")
			// Notify that we've started to write some data
			close(writing)

			// Wait until the test is ready for us to fail, then fail
			<-end
			slog.Info("resolver: returning error")
			// Emulates the behavior of returning an error before the deferred
			// call to close the gzip writer
			if true {
				return "", "", errors.New("failure resolving data")
			}

			defer func(gzw *gzip.Writer) {
				closeErr := gzw.Close()
				if closeErr != nil {
					s.Require().NoError(closeErr)
				}
			}(gzw)
			return "", "", nil
		}
	}

	// This channel gets notified/closed after the resolve fails and the `Put` fails.
	failed := make(chan struct{})
	itemAddress := uuid.New().String()
	go func() {
		// Notify that we're done with the Put call
		defer close(failed)
		slog.Info("put: adding an item to S3 in a separate goroutine")
		// Put an item into S3. This will fail
		_, _, putErr := s3Server.Put(ctx, resolver("test-failure"), "", itemAddress)
		if s.Error(putErr) {
			s.True(strings.HasSuffix(putErr.Error(), "failure resolving data"), putErr.Error())
		}
	}()

	// Don't attempt anything until we've started attempting to write to S3
	slog.Info("get: waiting for write to start")
	<-writing

	// Check to see if we can find the item that we're writing
	slog.Info("get: attempting to get item that is being written")
	_, _, _, _, ok, err := s3Server.Get(ctx, "", itemAddress)
	s.NoError(err)
	s.False(ok)

	// Notify the writer/resolver to fail now
	close(end)

	// Wait for failure, and test again to ensure item is still gone
	<-failed

	// Check again to see if we can find the failed item.
	_, _, _, _, ok, err = s3Server.Get(ctx, "", itemAddress)
	s.NoError(err)
	s.False(ok)
}

func (s *S3IntegrationSuite) TestPopulateServerSetHangChunked() {
	ctx := context.Background()
	defer leaktest.Check(s.T())()

	// Customize these as needed for your environment
	//endpoint := awsEndpoint // AWS
	endpoint := minioEndpoint // MinIO
	bucket := "rsstorage-minio-test"
	region := "us-east-1"

	// Try to use correct settings
	disableSSL := false
	forcePathStyle := false
	if endpoint == minioEndpoint {
		disableSSL = true
		forcePathStyle = true
	}

	endpointURL, _ := url.Parse("http://minio:9000")

	// commenting out the credentials for now so the test fails quickly
	// instead of hanging up
	s3Svc, err := s3server.NewS3Wrapper(s3.New(
		s3.Options{
			Region:             region,
			BaseEndpoint:       &endpoint,
			EndpointOptions:    s3.EndpointResolverOptions{DisableHTTPS: disableSSL},
			UsePathStyle:       forcePathStyle,
			EndpointResolverV2: &Resolver{URL: endpointURL},
			Credentials:        credentials.NewStaticCredentialsProvider("minio", "miniokey", ""),
			// For debugging, uncomment the following two lines to view the actual requests made by the AWS Go SDK.
			// These options add a lot of noise to the tests outputs, so they are disabled by default.
			//ClientLogMode:      aws.LogRequestWithBody | aws.LogResponseWithBody,
			//Logger:             logging.NewStandardLogger(os.Stdout),
		},
	))
	s.Require().NoError(err)
	s.Require().NotNil(s3Svc)

	// Create S3 bucket if using local MinIO Server
	if endpoint == minioEndpoint {
		_, err = s3Svc.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
		// Ignore errors if the bucket already exists.
		if err != nil {
			var bae *s3Types.BucketAlreadyExists
			var bao *s3Types.BucketAlreadyOwnedByYou

			if errors.As(err, &bae) || errors.As(err, &bao) {
				err = nil
			}
		}
		s.Require().NoError(err)
		defer func() {

			resp, s3Err := s3Svc.ListObjects(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)})
			s.Require().NoError(s3Err)

			for _, obj := range resp.Contents {
				_, delErr := s3Svc.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: obj.Key})
				s.Require().NoError(delErr)
			}

			_, deleteErr := s3Svc.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(bucket)})
			s.Require().NoError(deleteErr)
		}()
	}

	wn := &servertest.DummyWaiterNotifier{
		Ch: make(chan bool, 1),
	}
	s3Server := s3server.NewStorageServer(s3server.StorageServerArgs{
		Bucket:    bucket,
		Prefix:    "integration-test",
		Svc:       s3Svc,
		ChunkSize: 100 * 1024,
		Waiter:    wn,
		Notifier:  wn,
	})

	// This channel gets notified/closed after we start writing some data to the writer,
	// but before the write fails.
	writing := make(chan struct{})

	// This channel gets notified/closed when we're ready for the resolve function to fail.
	end := make(chan struct{})

	resolver := func(class string) types.Resolver {
		return func(w io.Writer) (string, string, error) {
			// Start writing some data to the resolver's writer
			_, writeErr := w.Write([]byte(fmt.Sprintf(testAssetData, class)))
			if writeErr != nil {
				return "", "", writeErr
			}
			gzw := gzip.NewWriter(w)

			slog.Info("resolver: wrote some data, instructing test to continue, but waiting for instruction to err")
			// Notify that we've started to write some data
			close(writing)

			// Wait until the test is ready for us to fail, then fail
			//<-end
			slog.Info("resolver: returning error")
			// Emulates the behavior of returning an error before the deferred
			// call to close the gzip writer
			if true {
				return "", "", errors.New("failure resolving data")
			}

			defer func(gzw *gzip.Writer) {
				closeErr := gzw.Close()
				if closeErr != nil {
					s.Require().NoError(closeErr)
				}
			}(gzw)
			return "", "", nil
		}
	}

	// This channel gets notified/closed after the resolve fails and the `Put` fails.
	failed := make(chan struct{})
	itemAddress := uuid.New().String()
	go func() {
		// Notify that we're done with the Put call
		defer close(failed)
		slog.Info("put: adding a chunked item to S3 in a separate goroutine")
		// Put an item into S3. This will fail
		_, _, putErr := s3Server.PutChunked(ctx, resolver("test-failure"), "", itemAddress, 100*1024)
		s.EqualError(putErr, "failure resolving data")
	}()

	// Don't attempt anything until we've started attempting to write to S3
	slog.Info("get: waiting for write to start")
	<-writing

	// Check to see if we can find the item that we're writing. Since this
	// is chunked data, it should appear now, even though it is incomplete.
	slog.Info("get: attempting to get item that is being written")
	// The chunked read waits for chunks that the failed write never makes.
	// Cancel its context when the test ends, so that the read stops.
	getCtx, cancelGet := context.WithCancel(ctx)
	defer cancelGet()
	rc, _, _, _, ok, err := s3Server.Get(getCtx, "", itemAddress)
	s.NoError(err)
	s.True(ok)
	if rc != nil {
		defer rc.Close()
	}

	// Notify the writer/resolver to fail now
	close(end)

	// Wait for failure, and test again to ensure item is still gone
	<-failed

	// Check again to see if we can find the failed item. It should have been
	// cleaned up when the Put failed.
	_, _, _, _, ok, err = s3Server.Get(ctx, "", itemAddress)
	s.NoError(err)
	s.False(ok)
}
