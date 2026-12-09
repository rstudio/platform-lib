package runnerfactory

// Copyright (C) 2022 by RStudio, PBC

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsqueue/queue"
)

type RunnerFactorySuite struct {
	suite.Suite
}

func TestRunnerFactorySuite(t *testing.T) {
	suite.Run(t, &RunnerFactorySuite{})
}

func (s *RunnerFactorySuite) SetupSuite() {
}

func (s *RunnerFactorySuite) TearDownSuite() {
}

type FakeRunnerOne struct {
	queue.BaseRunner
	ran bool
}

func (f *FakeRunnerOne) Run(ctx context.Context, work queue.RecursableWork) error {
	f.ran = true
	return nil
}

type FakeRunnerTwo struct {
	ran       bool
	stop      error
	accepting bool
}

func (f *FakeRunnerTwo) Run(ctx context.Context, work queue.RecursableWork) error {
	f.ran = true
	return nil
}

func (f *FakeRunnerTwo) Stop(timeout time.Duration) error {
	return f.stop
}

func (f *FakeRunnerTwo) Accepting() bool {
	return f.accepting
}

func (s *RunnerFactorySuite) TestNewRunner() {
	ctx := context.Background()
	types := &queue.DefaultQueueSupportedTypes{}
	r := NewRunnerFactory(RunnerFactoryConfig{SupportedTypes: types})
	s.Equal(&RunnerFactory{
		runners: make(map[uint64]queue.WorkRunner),
		types:   types,
	}, r)

	// Add two runners
	fr1 := &FakeRunnerOne{}
	fr2 := &FakeRunnerTwo{}
	r.Add(0, fr1)
	r.Add(1, fr2)
	s.Len(r.runners, 2)
	s.False(fr1.ran)
	s.False(fr2.ran)

	// Run something with the first runner
	err := r.Run(ctx, queue.RecursableWork{
		Work:     []byte{},
		WorkType: 0,
	})
	s.Require().NoError(err)
	s.True(fr1.ran)
	s.False(fr2.ran)

	// Run something with the second runner
	fr1.ran = false
	err = r.Run(ctx, queue.RecursableWork{
		Work:     []byte{},
		WorkType: 1,
	})
	s.Require().NoError(err)
	s.False(fr1.ran)
	s.True(fr2.ran)

	// Try to run something invalid
	err = r.Run(ctx, queue.RecursableWork{
		Work:     []byte{},
		WorkType: 2,
	})
	s.Require().EqualError(err, "invalid work type 2")
}

func (s *RunnerFactorySuite) TestRunnerConditional() {
	types := &queue.DefaultQueueSupportedTypes{}
	r := NewRunnerFactory(RunnerFactoryConfig{SupportedTypes: types})
	s.Equal(&RunnerFactory{
		runners: make(map[uint64]queue.WorkRunner),
		types:   types,
	}, r)

	yes := func() bool {
		return true
	}
	no := func() bool {
		return false
	}

	// Add a runner
	fr1 := &FakeRunnerOne{}
	fr2 := &FakeRunnerTwo{}
	r.AddConditional(0, yes, fr1)
	r.AddConditional(1, no, fr2)
	s.Len(r.runners, 2)
	s.Equal([]uint64{0}, r.types.Enabled())
}

func (s *RunnerFactorySuite) TestStop() {
	types := &queue.DefaultQueueSupportedTypes{}
	r := NewRunnerFactory(RunnerFactoryConfig{SupportedTypes: types})
	s.Equal(&RunnerFactory{
		runners: make(map[uint64]queue.WorkRunner),
		types:   types,
	}, r)

	// Add two runners
	fr1 := &FakeRunnerOne{}
	fr2 := &FakeRunnerTwo{}
	r.Add(6, fr1)
	r.Add(1, fr2)
	s.Len(r.runners, 2)

	s.ElementsMatch([]uint64{6, 1}, r.types.Enabled())

	// No errors
	s.Require().Nil(r.Stop(time.Millisecond * 100))
	s.Equal([]uint64{}, r.types.Enabled())

	// Error
	//fr2.stop = errors.New("stop error")
	//c.Assert(r.Stop(time.Millisecond*100), check.IsNil)
	//c.Check(r.types.Enabled(), check.DeepEquals, []uint64{})
}
