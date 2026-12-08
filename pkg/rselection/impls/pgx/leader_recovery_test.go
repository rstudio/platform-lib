package pgxelection

// Copyright (C) 2026 by Posit Software, PBC

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rselection/electiontypes"
)

// RecoverySuite holds Postgres-free unit tests for the leader's integrity
// check and step-down logic. It intentionally does not use the shared pgx
// pool, so it runs even under `go test -short`.
type RecoverySuite struct {
	suite.Suite
}

func TestRecoverySuite(t *testing.T) {
	suite.Run(t, &RecoverySuite{})
}

func newTestLeader(store ClusterPgStore, nodes map[string]*electiontypes.ClusterNode) *PgxLeader {
	return &PgxLeader{
		store:       store,
		notify:      FakePgNotifier{},
		nodes:       nodes,
		pingSuccess: true,
	}
}

// A node present in memory but absent from the store is pruned, and the check
// then reports healthy.
func (s *RecoverySuite) TestIntegrityPrunesDepartedNode() {
	store := &fakeStore{nodes: map[string]*electiontypes.ClusterNode{
		"a": {Name: "a", IP: "10.0.0.1"},
	}}
	leader := newTestLeader(store, map[string]*electiontypes.ClusterNode{
		"a_10.0.0.1": {Name: "a", IP: "10.0.0.1"},
		"b_10.0.0.2": {Name: "b", IP: "10.0.0.2"}, // not in store; should be pruned
	})

	s.Require().NoError(leader.clusterIntegrityErr())
	s.Require().Len(nodesOf(leader), 1)
	_, ok := nodesOf(leader)["b_10.0.0.2"]
	s.Require().False(ok)
}

// A node present in the store but absent from memory is an error and is NOT
// added to memory (it must be re-added by a real ping response).
func (s *RecoverySuite) TestIntegrityStoreOnlyNodeErrorsWithoutAdding() {
	store := &fakeStore{nodes: map[string]*electiontypes.ClusterNode{
		"a": {Name: "a", IP: "10.0.0.1"},
		"b": {Name: "b", IP: "10.0.0.2"},
	}}
	leader := newTestLeader(store, map[string]*electiontypes.ClusterNode{
		"a_10.0.0.1": {Name: "a", IP: "10.0.0.1"},
	})

	s.Require().Error(leader.clusterIntegrityErr())
	_, ok := nodesOf(leader)["b_10.0.0.2"]
	s.Require().False(ok)
}

func (s *RecoverySuite) TestIntegrityUnsuccessfulPingErrors() {
	leader := newTestLeader(&fakeStore{}, map[string]*electiontypes.ClusterNode{})
	leader.pingSuccess = false
	s.Require().Error(leader.clusterIntegrityErr())
}

func (s *RecoverySuite) TestIntegrityStoreErrorErrors() {
	store := &fakeStore{err: errors.New("db down")}
	leader := newTestLeader(store, map[string]*electiontypes.ClusterNode{})
	s.Require().Error(leader.clusterIntegrityErr())
}

// healthyLeader returns a leader whose integrity check passes (ping ok, store
// matches memory) with an injectable clock starting at t.
func healthyLeader(t time.Time, stepDown time.Duration) *PgxLeader {
	store := &fakeStore{nodes: map[string]*electiontypes.ClusterNode{
		"a": {Name: "a", IP: "10.0.0.1"},
	}}
	leader := newTestLeader(store, map[string]*electiontypes.ClusterNode{
		"a_10.0.0.1": {Name: "a", IP: "10.0.0.1"},
	})
	leader.stepDownTimeout = stepDown
	cur := t
	leader.now = func() time.Time { return cur }
	leader.setClockTEST = func(nt time.Time) { cur = nt }
	return leader
}

func (s *RecoverySuite) TestStepDownAfterSustainedFailure() {
	start := time.Unix(1_000_000, 0)
	leader := healthyLeader(start, 30*time.Second)

	// Healthy: no step-down, unhealthySince stays zero.
	s.Require().False(leader.evaluateHealth())
	s.Require().True(leader.unhealthySince.IsZero())

	// Force unhealthy via failing pings.
	leader.pingSuccess = false

	// First failure records the time but does not step down.
	s.Require().False(leader.evaluateHealth())
	s.Require().True(leader.unhealthySince.Equal(start))

	// Still within the timeout window.
	leader.setClockTEST(start.Add(29 * time.Second))
	s.Require().False(leader.evaluateHealth())

	// At/after the timeout, step down.
	leader.setClockTEST(start.Add(30 * time.Second))
	s.Require().True(leader.evaluateHealth())
}

func (s *RecoverySuite) TestStepDownResetsOnRecovery() {
	start := time.Unix(1_000_000, 0)
	leader := healthyLeader(start, 30*time.Second)

	leader.pingSuccess = false
	s.Require().False(leader.evaluateHealth())
	s.Require().False(leader.unhealthySince.IsZero())

	// Recover before the timeout elapses.
	leader.pingSuccess = true
	leader.setClockTEST(start.Add(10 * time.Second))
	s.Require().False(leader.evaluateHealth())
	s.Require().True(leader.unhealthySince.IsZero())

	// A later, separate failure must not immediately trip the timeout.
	leader.pingSuccess = false
	leader.setClockTEST(start.Add(11 * time.Second))
	s.Require().False(leader.evaluateHealth())
}

func (s *RecoverySuite) TestStepDownDisabledByZeroTimeout() {
	start := time.Unix(1_000_000, 0)
	leader := healthyLeader(start, 0) // disabled
	leader.pingSuccess = false

	s.Require().False(leader.evaluateHealth())
	leader.setClockTEST(start.Add(100 * time.Hour))
	s.Require().False(leader.evaluateHealth())
}

func (s *RecoverySuite) TestEvaluateHealthFiresIntegrityCallback() {
	var got []error
	store := &fakeStore{nodes: map[string]*electiontypes.ClusterNode{
		"a": {Name: "a", IP: "10.0.0.1"},
	}}
	leader := newTestLeader(store, map[string]*electiontypes.ClusterNode{
		"a_10.0.0.1": {Name: "a", IP: "10.0.0.1"},
	})
	leader.onIntegrityResult = func(err error) { got = append(got, err) }

	// Healthy check -> callback receives nil.
	leader.evaluateHealth()
	s.Require().Len(got, 1)
	s.Require().Nil(got[0])

	// Unhealthy check -> callback receives a non-nil error.
	leader.pingSuccess = false
	leader.evaluateHealth()
	s.Require().Len(got, 2)
	s.Require().NotNil(got[1])
}

func (s *RecoverySuite) TestPingNodesFiresPingCallback() {
	var results []bool
	var times []time.Time
	fixed := time.Unix(1_700_000_000, 0)
	leader := &PgxLeader{
		address:    "leader",
		chLeader:   "leader",
		chFollower: "follower",
		notify:     FakePgNotifier{},
		now:        func() time.Time { return fixed },
	}
	leader.onPingResult = func(success bool, t time.Time) {
		results = append(results, success)
		times = append(times, t)
	}
	ctx := context.Background()

	// Successful ping.
	leader.pingNodes(ctx)
	s.Require().Equal([]bool{true}, results)

	// Failed ping.
	leader.notify = FakePgNotifier{notifyErr: errors.New("down")}
	leader.pingNodes(ctx)
	s.Require().Equal([]bool{true, false}, results)

	// The callback receives the time the ping ran, from the injectable clock.
	s.Require().Equal([]time.Time{fixed, fixed}, times)
}

func otherLeaderPing() *electiontypes.ClusterPingRequest {
	return &electiontypes.ClusterPingRequest{
		ClusterNotification: electiontypes.ClusterNotification{
			MessageType: electiontypes.ClusterMessageTypePing,
			SrcAddr:     "another-leader",
			DstAddr:     "leader",
		},
	}
}

// A ping from another leader that arrives after the caller closed the stop
// channel must not panic, and must signal demotion without touching stop.
func (s *RecoverySuite) TestPingFromOtherLeaderAfterStopClosed() {
	stop := make(chan bool)
	close(stop)
	leader := &PgxLeader{address: "leader", stop: stop}
	demote := make(chan struct{}, 1)

	leader.handleLeaderPing(otherLeaderPing(), demote)

	s.Require().Len(demote, 1)
}

// Repeated pings from another leader must not block once a demotion is queued.
func (s *RecoverySuite) TestRepeatedPingsFromOtherLeaderDoNotBlock() {
	leader := &PgxLeader{address: "leader", stop: make(chan bool)}
	demote := make(chan struct{}, 1)

	done := make(chan struct{})
	go func() {
		defer close(done)
		leader.handleLeaderPing(otherLeaderPing(), demote)
		leader.handleLeaderPing(otherLeaderPing(), demote)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		s.T().Fatal("handleLeaderPing blocked on a second ping from another leader")
	}
	s.Require().Len(demote, 1)
}
