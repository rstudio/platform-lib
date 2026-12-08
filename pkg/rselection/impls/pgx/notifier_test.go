package pgxelection

// Copyright (C) 2022 by RStudio, PBC

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rselection/electiontypes"
	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/listener"
	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/listeners/postgrespgx"
)

type NotifierSuite struct {
	suite.Suite

	pool *pgxpool.Pool
}

func TestNotifierSuite(t *testing.T) {
	suite.Run(t, &NotifierSuite{})
}

func (s *NotifierSuite) SetupSuite() {
	if testing.Short() {
		s.T().Skip("NotifierSuite only runs on Postgres")
	}

	var err error
	s.pool, err = EphemeralPgxPool("postgres")
	s.Require().NoError(err)
}

func (s *NotifierSuite) TearDownSuite() {
	if testing.Short() {
		s.T().Skip("NotifierSuite only runs on Postgres")
	}

	s.pool.Close()
}

func (s *NotifierSuite) TestSafeChannelName() {
	s.Require().Equal("channel-name", safeChannelName("channel-name"))
	s.Require().Equal("711f3d7bab0f98a92ea06fc0e89ad479", safeChannelName("unsafe-and-very-long-channel-name-unsafe-and-very-long-channel-name"))
}

func (s *NotifierSuite) TestNotify() {
	ctx := context.Background()
	channel := s.T().Name()
	notifier := &PgxPgNotifier{
		pool: s.pool,
	}
	matcher := listener.NewMatcher("MessageType")
	matcher.Register(electiontypes.ClusterMessageTypePing, &electiontypes.ClusterPingRequest{})
	plf := postgrespgx.NewPgxListener(postgrespgx.PgxListenerArgs{
		Name:       channel,
		Pool:       s.pool,
		Matcher:    matcher,
		IpReporter: postgrespgx.NewPgxIPReporter(s.pool),
	})
	defer plf.Stop()

	ping1 := &electiontypes.ClusterPingRequest{
		ClusterNotification: electiontypes.ClusterNotification{
			MessageType: electiontypes.ClusterMessageTypePing,
			GuidVal:     "123",
		},
	}
	ping2 := &electiontypes.ClusterPingRequest{
		ClusterNotification: electiontypes.ClusterNotification{
			MessageType: electiontypes.ClusterMessageTypePing,
			GuidVal:     "456",
		},
	}

	items, errs, err := plf.Listen()
	s.Require().NoError(err)
	go func() {
		b1, err := json.Marshal(ping1)
		s.Require().NoError(err)
		b2, err := json.Marshal(ping2)
		s.Require().NoError(err)
		notifier.Notify(ctx, "wrong-channel", b1)
		notifier.Notify(ctx, channel, b2)
	}()

	select {
	case err := <-errs:
		s.T().Fatalf("error received: %s", err)
	case n := <-items:
		s.Require().Equal(ping2, n)
	}
}
