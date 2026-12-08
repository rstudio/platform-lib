package agent

// Copyright (C) 2022 by RStudio, PBC

import (
	"math"
	"testing"

	"github.com/stretchr/testify/suite"
)

type ConcurrencySuite struct {
	suite.Suite

	defaults     map[int64]int64
	priorities   map[int64]int64
	priorityList []int64
}

func TestConcurrencySuite(t *testing.T) {
	suite.Run(t, &ConcurrencySuite{})
}

func (s *ConcurrencySuite) SetupSuite() {
	s.priorityList = []int64{1, 3}
	s.priorities = map[int64]int64{
		1: 99,
	}
	s.defaults = map[int64]int64{
		1: 2,
		3: 2,
	}
}

func (s *ConcurrencySuite) TestInt64InSlice() {
	one := int64(1)
	two := int64(2)
	three := int64(3)
	s.True(Int64InSlice(int64(1), []int64{one, two, three}))
	s.True(Int64InSlice(int64(2), []int64{three, two, one}))
	s.True(Int64InSlice(int64(3), []int64{two, three, one}))
	s.False(Int64InSlice(int64(5), []int64{one, two, three}))
}

func (s *ConcurrencySuite) TestConcurrencies() {
	e, err := Concurrencies(s.defaults, s.priorities, s.priorityList)
	s.NoError(err)
	s.Equal(&ConcurrencyEnforcer{
		concurrencies: map[int64]int64{
			1: 99,
			3: 2,
		},
	}, e)
}

func (s *ConcurrencySuite) TestVerifyOk() {
	e, err := Concurrencies(s.defaults, s.priorities, s.priorityList)
	s.NoError(err)
	err = e.Verify()
	s.Require().NoError(err)
}

func (s *ConcurrencySuite) TestVerifyFail() {
	priorities := map[int64]int64{
		1: 99,
		3: 100,
	}

	e, err := Concurrencies(s.defaults, priorities, s.priorityList)
	s.NoError(err)
	err = e.Verify()
	s.EqualError(err, "Higher priorities may not have lower concurrency "+
		"settings than lower priorities")
}

type checkCase struct {
	jobCount    int64
	ok          bool
	maxPriority uint64
}

func (s *ConcurrencySuite) TestCheck() {
	e, err := Concurrencies(s.defaults, s.priorities, s.priorityList)
	s.NoError(err)

	for _, testCase := range []checkCase{
		{
			jobCount:    0,
			ok:          true,
			maxPriority: math.MaxInt32,
		},
		{
			jobCount:    2,
			ok:          true,
			maxPriority: 1,
		},
		{
			jobCount:    100,
			ok:          false,
			maxPriority: 0,
		},
	} {
		ok, maxPriority := e.Check(testCase.jobCount)
		s.Equal(testCase.ok, ok)
		s.Equal(testCase.maxPriority, maxPriority)
	}
}
