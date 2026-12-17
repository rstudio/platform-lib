package groups

// Copyright (C) 2022 by RStudio, PBC

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type GroupQueueEndRunnerFactorySuite struct {
	suite.Suite
}

func TestGroupQueueEndRunnerFactorySuite(t *testing.T) {
	suite.Run(t, &GroupQueueEndRunnerFactorySuite{})
}

func (s *GroupQueueEndRunnerFactorySuite) SetupSuite() {
}

func (s *GroupQueueEndRunnerFactorySuite) TearDownSuite() {
}

func (s *GroupQueueEndRunnerFactorySuite) TestNewRunner() {
	r := NewGroupQueueEndRunnerFactory()
	s.Equal(&DefaultGroupQueueEndRunnerFactory{
		runners: make(map[uint8]GroupQueueEndRunner, 0),
	}, r)
}

type fakeRunner struct {
	err error
}

func (f *fakeRunner) Run(work []byte) error {
	return f.err
}

func (s *GroupQueueEndRunnerFactorySuite) TestAddRunner() {
	r := NewGroupQueueEndRunnerFactory()
	runner := &fakeRunner{}
	r.AddRunner(uint8(1), runner)
	s.Equal(map[uint8]GroupQueueEndRunner{
		uint8(1): runner,
	}, r.runners)
}

func (s *GroupQueueEndRunnerFactorySuite) TestGetRunner() {
	r := NewGroupQueueEndRunnerFactory()
	runner := &fakeRunner{}
	r.AddRunner(uint8(1), runner)

	// Get an existing runner
	got, err := r.GetRunner(uint8(1))
	s.Require().NoError(err)
	s.Equal(runner, got)

	// Get a runner that doesn't exist
	_, err = r.GetRunner(uint8(2))
	s.Require().Error(err)
}
