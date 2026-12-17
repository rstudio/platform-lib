package postgrespgx

// Copyright (C) 2025 by Posit Software, PBC.

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/listener"
)

type ListenerFactorySuite struct {
	suite.Suite
}

func TestListenerFactorySuite(t *testing.T) {
	suite.Run(t, &ListenerFactorySuite{})
}

func (s *ListenerFactorySuite) TestNewListener() {
	pool := &pgxpool.Pool{}
	ipRep := &listener.TestIPReporter{}

	l2 := NewListenerFactory(ListenerFactoryArgs{Pool: pool, IpReporter: ipRep})
	s.Equal(&ListenerFactory{
		pool:       pool,
		ipReporter: ipRep,
	}, l2)
}
