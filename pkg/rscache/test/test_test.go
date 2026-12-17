package test

// Copyright (C) 2022 by RStudio, PBC

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type TempDirHelperSuite struct {
	suite.Suite
}

func TestTempDirHelperSuite(t *testing.T) {
	suite.Run(t, &TempDirHelperSuite{})
}

// perform some common checks and return the path we were using.
func (s *TempDirHelperSuite) checkHelper(h TempDirHelper) string {
	// before setup, dir is not set.
	s.Equal("", h.Dir())

	// after setup, we should have a directory that exists.
	err := h.SetUp()
	s.Require().NoError(err)
	dir := h.Dir()
	s.NotEqual("", dir)

	// after teardown, we should no longer have a configured directory and
	// the previously configured one has been deleted.
	err = h.TearDown()
	s.Require().NoError(err)
	s.Equal("", h.Dir())

	// double-deletion is not a problem
	err = h.TearDown()
	s.Require().NoError(err)

	return dir
}

func (s *TempDirHelperSuite) TestHelper() {
	h := NewTempDirHelper()

	s.checkHelper(h) // ignoring return
}
