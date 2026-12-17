package postgrespq

// Copyright (C) 2025 by Posit Software, PBC.

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type ListenerFactorySuite struct {
	suite.Suite
}

func TestListenerFactorySuite(t *testing.T) {
	suite.Run(t, &ListenerFactorySuite{})
}

func (s *ListenerFactorySuite) TestNewListener() {
	fakeFactory := &testFactory{}
	l3 := NewListenerFactory(ListenerFactoryArgs{
		Factory: fakeFactory,
	})
	s.Equal(&ListenerFactory{
		factory: fakeFactory,
	}, l3)
}
