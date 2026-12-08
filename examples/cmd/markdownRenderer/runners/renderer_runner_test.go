package runners

// Copyright (C) 2022 by RStudio, PBC

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/examples/cmd/markdownRenderer/queuetypes"
	"github.com/rstudio/platform-lib/v4/pkg/rscache/test"
	"github.com/rstudio/platform-lib/v4/pkg/rsqueue/queue"
	"github.com/rstudio/platform-lib/v4/pkg/rsstorage"
)

type RendererRunnerSuite struct {
	suite.Suite

	tempdir test.TempDirHelper
}

func TestRendererRunnerSuite(t *testing.T) {
	suite.Run(t, &RendererRunnerSuite{})
}

var sampleMarkdown = `
# Markdown Test Document

# Subheading

Hi, here's some text with a [link](https://www.google.com).'
`

var expectedHtml = `<h1 id="markdown-test-document">Markdown Test Document</h1>

<h1 id="subheading">Subheading</h1>

<p>Hi, here&rsquo;s some text with a <a href="https://www.google.com" target="_blank">link</a>.&rsquo;</p>
`

func (s *RendererRunnerSuite) TestType() {
	s.Require().Equal(queuetypes.WorkTypeMarkdown, RendererWork{}.Type())
}

func (s *RendererRunnerSuite) TestAddress() {
	r := RendererWork{SHA: "mysha"}
	s.Require().Equal("v1_markdown_mysha.html", r.Address())
}

func (s *RendererRunnerSuite) TestNewRendererWork() {
	r, err := NewRendererWork(sampleMarkdown)
	s.Require().NoError(err)

	s.Require().Equal("de20414117eeca031a8bb70917117be85bf2d65e56a65557184e71f742e99fc6", r.SHA)
}

func (s *RendererRunnerSuite) TestNewRunner() {
	server := &rsstorage.DummyStorageServer{}
	r := NewRendererRunner(server)
	s.Equal(&RendererRunner{
		server: server,
	}, r)
}

func (s *RendererRunnerSuite) TestRunUnmarshalError() {
	server := &rsstorage.DummyStorageServer{}
	r := NewRendererRunner(server)
	bWork := []byte("bad")
	err := r.Run(context.Background(), queue.RecursableWork{Work: bWork})
	s.EqualError(err, "invalid character 'b' looking for beginning of value")
}

func (s *RendererRunnerSuite) TestRunCacheError() {
	server := &rsstorage.DummyStorageServer{
		PutErr: errors.New("cache error"),
	}
	r := NewRendererRunner(server)
	w, err := NewRendererWork(sampleMarkdown)
	s.Require().NoError(err)
	bWork, err := json.Marshal(w)
	s.Require().NoError(err)
	err = r.Run(context.Background(), queue.RecursableWork{Work: bWork})
	s.EqualError(err, "renderer_runner error: cache error")
}

func (s *RendererRunnerSuite) TestRunOk() {
	server := &rsstorage.DummyStorageServer{}
	r := NewRendererRunner(server)
	w, err := NewRendererWork(sampleMarkdown)
	s.Require().NoError(err)
	bWork, err := json.Marshal(w)
	s.Require().NoError(err)
	err = r.Run(context.Background(), queue.RecursableWork{Work: bWork})
	s.NoError(err)
	s.Equal(1, server.PutCalled)
}

func (s *RendererRunnerSuite) TestResolverSuccess() {
	server := &rsstorage.DummyStorageServer{}
	r := NewRendererRunner(server)
	w := bytes.NewBuffer([]byte{})
	work, err := NewRendererWork(sampleMarkdown)
	s.Require().NoError(err)
	_, _, err = r.getResolverText(&work)(w)
	s.Require().NoError(err)

	// Check the output.
	s.Require().Equal(expectedHtml, w.String())
}
