package utils

// Copyright (C) 2022 by RStudio, PBC

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/suite"
)

type UtilsSuite struct {
	suite.Suite
}

func TestUtilsSuite(t *testing.T) {
	suite.Run(t, &UtilsSuite{})
}

func (s *UtilsSuite) TestIsSqliteLockError() {
	// nil
	s.False(IsSqliteLockError(nil))

	// false
	someError := errors.New("some error")
	s.False(IsSqliteLockError(someError))

	// true
	sqliteError := errors.New("database is locked")
	s.True(IsSqliteLockError(sqliteError))

	// true
	sqliteError = errors.New("database schema is locked: main")
	s.True(IsSqliteLockError(sqliteError))
}
