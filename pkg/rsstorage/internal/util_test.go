package internal

// Copyright (C) 2022 by RStudio, PBC

import (
	"fmt"
	"regexp"
	"testing"

	"github.com/stretchr/testify/suite"
)

type UtilSuite struct {
	suite.Suite
}

func TestUtilSuite(t *testing.T) {
	suite.Run(t, &UtilSuite{})
}

func (s *UtilSuite) TestInt64Min() {
	s.Equal(int64(-1), MinInt64(-1, 42))
	s.Equal(int64(1), MinInt64(42, 1))
}

func (s *UtilSuite) TestInt64Max() {
	s.Equal(int64(42), MaxInt64(-1, 42))
	s.Equal(int64(42), MaxInt64(42, 1))
}

func (s *UtilSuite) TestRandomString() {
	// TODO: Is it a problem that we use a-zA-Z when building random
	// strings? Some contexts treat characters in a case-insensitive way.
	validRE, err := regexp.Compile("^[a-zA-Z][a-zA-Z0-9]*$")
	s.Require().NoError(err)
	for _, n := range []int{1, 10, 100} {
		for i := 0; i < 1000; i++ {
			str := RandomString(n)
			comment := fmt.Sprintf("Checking if %s looks like a well-formed random string", str)
			s.Len(str, n, comment)
			s.True(validRE.MatchString(str), comment)
		}
	}
}

func (s *UtilSuite) TestNotEmptyJoin() {
	caseA := []string{"one", "two", "three"}
	caseB := []string{"", "one", "", "two", "", "three", ""}
	outputA := NotEmptyJoin(caseA, "/")
	s.Require().Equal("one/two/three", outputA)
	outputB := NotEmptyJoin(caseB, "/")
	s.Require().Equal(outputA, outputB)
}
