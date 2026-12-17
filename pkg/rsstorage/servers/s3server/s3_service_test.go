package s3server

// Copyright (C) 2022 by RStudio, PBC

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/jarcoal/httpmock"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsstorage/internal/servertest"
)

type S3WrapperSuite struct {
	suite.Suite
}

func TestS3WrapperSuite(t *testing.T) {
	suite.Run(t, &S3WrapperSuite{})
}

// newTestS3Client constructs a *s3.Client wired through the supplied
// http.Client so tests can stub responses with httpmock.
func newTestS3Client(httpClient *http.Client) *s3.Client {
	return s3.New(s3.Options{
		Region:      "us-east-1",
		HTTPClient:  httpClient,
		Credentials: aws.AnonymousCredentials{},
	})
}

func (s *S3WrapperSuite) TestCreateBucket() {
	client := http.Client{}
	httpmock.ActivateNonDefault(&client)
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder(
		"PUT",
		`https://foo.s3.us-east-1.amazonaws.com/`,
		httpmock.NewStringResponder(http.StatusNotFound, ``),
	)

	wrapper, err := NewS3Wrapper(newTestS3Client(&client))
	s.Require().NoError(err)
	s.Require().NotNil(wrapper)

	input := &s3.CreateBucketInput{
		Bucket: aws.String("foo"),
	}
	_, err = wrapper.CreateBucket(context.Background(), input)
	s.Require().Error(err)
	s.Require().True(strings.Contains(err.Error(), "StatusCode: 404"))
}

func (s *S3WrapperSuite) TestHeadObject() {
	client := http.Client{}
	httpmock.ActivateNonDefault(&client)
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder(
		"HEAD",
		`https://foo.s3.us-east-1.amazonaws.com/foo`,
		httpmock.NewStringResponder(http.StatusNotFound, ``),
	)

	wrapper, err := NewS3Wrapper(newTestS3Client(&client))
	s.Require().NoError(err)
	s.Require().NotNil(wrapper)

	input := &s3.HeadObjectInput{
		Bucket: aws.String("foo"),
		Key:    aws.String("foo"),
	}
	_, err = wrapper.HeadObject(context.Background(), input)
	s.Require().Error(err)
	s.Require().True(strings.Contains(err.Error(), "StatusCode: 404"))
}

func (s *S3WrapperSuite) TestGetObject() {
	client := http.Client{}

	httpmock.ActivateNonDefault(&client)
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder(
		"GET",
		`https://foo.s3.us-east-1.amazonaws.com/foo?x-id=GetObject`,
		httpmock.NewStringResponder(http.StatusNotFound, ``),
	)

	wrapper, err := NewS3Wrapper(newTestS3Client(&client))
	s.Require().NoError(err)
	s.Require().NotNil(wrapper)

	input := &s3.GetObjectInput{
		Bucket: aws.String("foo"),
		Key:    aws.String("foo"),
	}
	_, err = wrapper.GetObject(context.Background(), input)
	s.Require().Error(err)
	s.Require().True(strings.Contains(err.Error(), "StatusCode: 404"))
}

func (s *S3WrapperSuite) TestDeleteObject() {
	client := http.Client{}

	httpmock.ActivateNonDefault(&client)
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder(
		"DELETE",
		`https://foo.s3.us-east-1.amazonaws.com/foo?x-id=DeleteObject`,
		httpmock.NewStringResponder(http.StatusNotFound, ``),
	)

	wrapper, err := NewS3Wrapper(newTestS3Client(&client))
	s.Require().NoError(err)
	s.Require().NotNil(wrapper)

	input := &s3.DeleteObjectInput{
		Bucket: aws.String("foo"),
		Key:    aws.String("foo"),
	}
	_, err = wrapper.DeleteObject(context.Background(), input)
	s.Require().Error(err)
	s.Require().True(strings.Contains(err.Error(), "StatusCode: 404"))
}

func (s *S3WrapperSuite) TestMoveObject() {
	client := http.Client{}

	httpmock.ActivateNonDefault(&client)
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder(
		"HEAD",
		`https://foo.s3.us-east-1.amazonaws.com/foo`,
		httpmock.NewStringResponder(http.StatusNotFound, ``),
	)

	wrapper, err := NewS3Wrapper(newTestS3Client(&client))
	s.Require().NoError(err)
	s.Require().NotNil(wrapper)

	_, err = wrapper.MoveObject(context.Background(), "foo", "foo", "foo2", "newFoo")

	s.Require().Error(err)
	s.Require().True(strings.Contains(err.Error(), "StatusCode: 404"))
}

func (s *S3WrapperSuite) TestCopyObject() {
	client := http.Client{}

	httpmock.ActivateNonDefault(&client)
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder(
		"HEAD",
		`https://foo.s3.us-east-1.amazonaws.com/foo`,
		httpmock.NewStringResponder(http.StatusNotFound, ``),
	)

	wrapper, err := NewS3Wrapper(newTestS3Client(&client))
	s.Require().NoError(err)
	s.Require().NotNil(wrapper)

	_, err = wrapper.CopyObject(context.Background(), "foo", "foo", "foo2", "newFoo")
	s.Require().Error(err)
	s.Require().True(strings.Contains(err.Error(), "StatusCode: 404"))
}

func (s *S3WrapperSuite) TestListObjects() {
	client := http.Client{}

	httpmock.ActivateNonDefault(&client)
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder("GET", `https://sync.s3.us-east-1.amazonaws.com/?list-type=2&prefix=bin%2F3.5-xenial`,
		httpmock.NewStringResponder(http.StatusOK, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>sync</Name>
  <Prefix>bin/3.5-xenial/</Prefix>
  <IsTruncated>false</IsTruncated>
  <Contents>
    <Key>ABCDEFG.json</Key>
  </Contents>
  <Contents>
    <Key>HIJKLMN.tar.gz</Key>
  </Contents>
  <Contents>
    <Key>OPQRSTU.zip</Key>
  </Contents>
  <Contents>
    <Key>nothing</Key>
  </Contents>
</ListBucketResult>`))
	httpmock.RegisterResponder("GET", `https://no-sync.s3.us-east-1.amazonaws.com/?list-type=2&prefix=bin%2F3.5-xenial`,
		httpmock.NewStringResponder(http.StatusNotFound, ``))

	wrapper, err := NewS3Wrapper(newTestS3Client(&client))
	s.Require().NoError(err)
	s.Require().NotNil(wrapper)

	ctx := context.Background()
	bucket := "no-sync"
	prefix := "bin/3.5-xenial"
	files, err := wrapper.ListObjects(ctx, &s3.ListObjectsV2Input{Bucket: &bucket, Prefix: &prefix})
	s.Require().Error(err)
	s.Require().True(strings.Contains(err.Error(), "StatusCode: 404"))
	s.Require().Nil(files)

	bucket = "sync"
	files, err = wrapper.ListObjects(ctx, &s3.ListObjectsV2Input{Bucket: &bucket, Prefix: &prefix})
	s.Require().NoError(err)

	var contents []string
	for _, content := range files.Contents {
		contents = append(contents, *content.Key)
	}
	s.Equal([]string{"ABCDEFG.json", "HIJKLMN.tar.gz", "OPQRSTU.zip", "nothing"}, contents)
}

func (s *S3WrapperSuite) TestSetStorageS3Validate() {

	svc, err := NewS3Wrapper(s3.New(s3.Options{
		Region:      "us-east-1",
		Credentials: aws.AnonymousCredentials{},
	}))
	s.Require().NoError(err)
	s.Require().NotNil(svc)

	wn := &servertest.DummyWaiterNotifier{}
	s3srv := NewStorageServer(StorageServerArgs{
		Bucket:    "packages",
		Prefix:    "s3",
		Svc:       svc,
		ChunkSize: 4096,
		Waiter:    wn,
		Notifier:  wn,
	})

	err = s3srv.(*StorageServer).Validate(context.Background())
	s.Require().Error(err)
}

func (s *S3WrapperSuite) TestNewS3WrapperNilClient() {
	_, err := NewS3Wrapper(nil)
	s.Require().Error(err)
	s.Require().Equal("unable to create S3 wrapper, S3 client is nil", err.Error())
}

func (s *S3WrapperSuite) TestKmsEncrypted() {
	client := http.Client{}
	wrapper, err := NewS3Wrapper(newTestS3Client(&client))
	s.Require().NoError(err)
	s.Require().False(wrapper.KmsEncrypted())
}

func (s *S3WrapperSuite) TestDeleteBucket() {
	client := http.Client{}
	httpmock.ActivateNonDefault(&client)
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder(
		"DELETE",
		`https://test-bucket.s3.us-east-1.amazonaws.com/`,
		httpmock.NewStringResponder(http.StatusNoContent, ``),
	)

	wrapper, err := NewS3Wrapper(newTestS3Client(&client))
	s.Require().NoError(err)

	_, err = wrapper.DeleteBucket(context.Background(), &s3.DeleteBucketInput{
		Bucket: aws.String("test-bucket"),
	})
	s.Require().NoError(err)
}

func (s *S3WrapperSuite) TestDeleteBucketError() {
	client := http.Client{}
	httpmock.ActivateNonDefault(&client)
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder(
		"DELETE",
		`https://test-bucket.s3.us-east-1.amazonaws.com/`,
		httpmock.NewStringResponder(http.StatusForbidden, ``),
	)

	wrapper, err := NewS3Wrapper(newTestS3Client(&client))
	s.Require().NoError(err)

	_, err = wrapper.DeleteBucket(context.Background(), &s3.DeleteBucketInput{
		Bucket: aws.String("test-bucket"),
	})
	s.Require().Error(err)
	s.Require().Contains(err.Error(), "deleting an S3 bucket")
}

func (s *S3WrapperSuite) TestMoveObjectSuccess() {
	client := http.Client{}
	httpmock.ActivateNonDefault(&client)
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder(
		"HEAD",
		`https://source-bucket.s3.us-east-1.amazonaws.com/source-key`,
		httpmock.NewStringResponder(http.StatusOK, ``),
	)

	httpmock.RegisterResponder(
		"PUT",
		`https://dest-bucket.s3.us-east-1.amazonaws.com/dest-key?x-id=CopyObject`,
		httpmock.NewStringResponder(http.StatusOK, `<CopyObjectResult><ETag>"etag"</ETag></CopyObjectResult>`),
	)

	httpmock.RegisterResponder(
		"DELETE",
		`https://source-bucket.s3.us-east-1.amazonaws.com/source-key?x-id=DeleteObject`,
		httpmock.NewStringResponder(http.StatusNoContent, ``),
	)

	wrapper, err := NewS3Wrapper(newTestS3Client(&client))
	s.Require().NoError(err)

	_, err = wrapper.MoveObject(context.Background(), "source-bucket", "source-key", "dest-bucket", "dest-key")
	s.Require().NoError(err)
}

func (s *S3WrapperSuite) TestMoveObjectCopyError() {
	client := http.Client{}
	httpmock.ActivateNonDefault(&client)
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder(
		"HEAD",
		`https://source-bucket.s3.us-east-1.amazonaws.com/source-key`,
		httpmock.NewStringResponder(http.StatusOK, ``),
	)

	httpmock.RegisterResponder(
		"PUT",
		`https://dest-bucket.s3.us-east-1.amazonaws.com/dest-key?x-id=CopyObject`,
		httpmock.NewStringResponder(http.StatusForbidden, ``),
	)

	wrapper, err := NewS3Wrapper(newTestS3Client(&client))
	s.Require().NoError(err)

	_, err = wrapper.MoveObject(context.Background(), "source-bucket", "source-key", "dest-bucket", "dest-key")
	s.Require().Error(err)
	s.Require().Contains(err.Error(), "moving an S3 object")
}

func (s *S3WrapperSuite) TestMoveObjectDeleteError() {
	client := http.Client{}
	httpmock.ActivateNonDefault(&client)
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder(
		"HEAD",
		`https://source-bucket.s3.us-east-1.amazonaws.com/source-key`,
		httpmock.NewStringResponder(http.StatusOK, ``),
	)

	httpmock.RegisterResponder(
		"PUT",
		`https://dest-bucket.s3.us-east-1.amazonaws.com/dest-key?x-id=CopyObject`,
		httpmock.NewStringResponder(http.StatusOK, `<CopyObjectResult><ETag>"etag"</ETag></CopyObjectResult>`),
	)

	httpmock.RegisterResponder(
		"DELETE",
		`https://source-bucket.s3.us-east-1.amazonaws.com/source-key?x-id=DeleteObject`,
		httpmock.NewStringResponder(http.StatusForbidden, ``),
	)

	wrapper, err := NewS3Wrapper(newTestS3Client(&client))
	s.Require().NoError(err)

	_, err = wrapper.MoveObject(context.Background(), "source-bucket", "source-key", "dest-bucket", "dest-key")
	s.Require().Error(err)
	s.Require().Contains(err.Error(), "deleting source object after move")
}

func (s *S3WrapperSuite) TestCopyObjectSuccess() {
	client := http.Client{}
	httpmock.ActivateNonDefault(&client)
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder(
		"HEAD",
		`https://source-bucket.s3.us-east-1.amazonaws.com/source-key`,
		httpmock.NewStringResponder(http.StatusOK, ``),
	)

	httpmock.RegisterResponder(
		"PUT",
		`https://dest-bucket.s3.us-east-1.amazonaws.com/dest-key?x-id=CopyObject`,
		httpmock.NewStringResponder(http.StatusOK, `<CopyObjectResult><ETag>"etag"</ETag></CopyObjectResult>`),
	)

	wrapper, err := NewS3Wrapper(newTestS3Client(&client))
	s.Require().NoError(err)

	_, err = wrapper.CopyObject(context.Background(), "source-bucket", "source-key", "dest-bucket", "dest-key")
	s.Require().NoError(err)
}

func (s *S3WrapperSuite) TestCopyObjectCopyError() {
	client := http.Client{}
	httpmock.ActivateNonDefault(&client)
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder(
		"HEAD",
		`https://source-bucket.s3.us-east-1.amazonaws.com/source-key`,
		httpmock.NewStringResponder(http.StatusOK, ``),
	)

	httpmock.RegisterResponder(
		"PUT",
		`https://dest-bucket.s3.us-east-1.amazonaws.com/dest-key?x-id=CopyObject`,
		httpmock.NewStringResponder(http.StatusForbidden, ``),
	)

	wrapper, err := NewS3Wrapper(newTestS3Client(&client))
	s.Require().NoError(err)

	_, err = wrapper.CopyObject(context.Background(), "source-bucket", "source-key", "dest-bucket", "dest-key")
	s.Require().Error(err)
}
