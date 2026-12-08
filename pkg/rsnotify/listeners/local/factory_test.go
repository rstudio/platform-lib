package local

// Copyright (C) 2022 by RStudio, PBC.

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

type fakeStore struct {
	llf *ListenerProvider
}

func (f *fakeStore) GetLocalListenerFactory() *ListenerProvider {
	return f.llf
}

func (s *ListenerFactorySuite) TestNewListener() {
	llf := NewListenerProvider(ListenerProviderArgs{})
	cstore := &fakeStore{
		llf: llf,
	}
	l := NewListenerFactory(cstore.GetLocalListenerFactory())
	s.Equal(&ListenerFactory{
		llf: llf,
	}, l)
}
