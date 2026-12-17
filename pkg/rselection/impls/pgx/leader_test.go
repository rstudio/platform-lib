package pgxelection

// Copyright (C) 2022 by RStudio, PBC

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rselection"
	"github.com/rstudio/platform-lib/v4/pkg/rselection/electiontypes"
	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/broadcaster"
	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/listener"
	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/listeners/postgrespgx"
)

type fakeTaskHandler struct {
	verify <-chan chan bool
}

func (f *fakeTaskHandler) Handle(b broadcaster.Broadcaster) {}

func (f *fakeTaskHandler) Register(name string, task rselection.Task) {}

func (f *fakeTaskHandler) Stop() {}

func (f *fakeTaskHandler) Verify() <-chan chan bool {
	return f.verify
}

type FakePgNotifier struct {
	notifyErr error
}

func (f FakePgNotifier) Notify(ctx context.Context, channel string, msgBytes []byte) error {
	return f.notifyErr
}

type LeaderSuite struct {
	suite.Suite

	dbname string
	pool   *pgxpool.Pool
}

func TestLeaderSuite(t *testing.T) {
	suite.Run(t, &LeaderSuite{})
}

func (s *LeaderSuite) SetupSuite() {
	if testing.Short() {
		s.T().Skip("LeaderSuite only runs on Postgres")
	}

	var err error
	s.pool, err = EphemeralPgxPool("postgres")
	s.Require().NoError(err)
}

func (s *LeaderSuite) TearDownSuite() {
	if testing.Short() {
		s.T().Skip("LeaderSuite only runs on Postgres")
	}

	s.pool.Close()
}

type fakeStore struct {
	nodes map[string]*electiontypes.ClusterNode
	err   error
}

// nodesOf returns a copy of the leader's nodes map. The leader changes the map
// from its own goroutines, so read it only under the leader's mutex.
func nodesOf(leader *PgxLeader) map[string]*electiontypes.ClusterNode {
	leader.mutex.RLock()
	defer leader.mutex.RUnlock()
	return maps.Clone(leader.nodes)
}

func (f *fakeStore) Nodes() (map[string]*electiontypes.ClusterNode, error) {
	return f.nodes, f.err
}

func (s *LeaderSuite) TestLeaderLeadStartStopSelfAware() {
	defer leaktest.Check(s.T())()

	channel := s.T().Name()

	matcher := listener.NewMatcher("MessageType")
	matcher.Register(electiontypes.ClusterMessageTypePingResponse, &electiontypes.ClusterPingResponse{})
	matcher.Register(electiontypes.ClusterMessageTypePing, &electiontypes.ClusterPingRequest{})
	matcher.Register(electiontypes.ClusterMessageTypeNodes, &electiontypes.ClusterNodesNotification{})
	plf := postgrespgx.NewPgxListener(postgrespgx.PgxListenerArgs{
		Name:       channel + "_leader",
		Pool:       s.pool,
		Matcher:    matcher,
		IpReporter: postgrespgx.NewPgxIPReporter(s.pool),
	})
	defer plf.Stop()
	awbStop := make(chan bool)
	awb, err := broadcaster.NewNotificationBroadcaster(plf, awbStop)
	defer func() {
		awbStop <- true
	}()
	s.Require().NoError(err)
	cstore := &fakeStore{
		nodes: map[string]*electiontypes.ClusterNode{
			"one": {
				Name: "one",
				IP:   "192.168.50.10",
			},
			"two": {
				Name: "two",
				IP:   "192.168.50.11",
				Ping: time.Now(),
			},
			"leader_" + awb.IP(): {
				Name: "leader",
				IP:   awb.IP(),
			},
		},
	}
	waitCh := make(chan bool, 2)
	defer close(waitCh)
	notifier := &dummyNotifier{
		msgs: make([]notification, 0),
		wait: waitCh,
	}
	leader := &PgxLeader{
		awb:         awb,
		store:       cstore,
		taskHandler: &fakeTaskHandler{},
		chLeader:    "leader",
		chFollower:  "follower",
		address:     "leader",
		notify:      notifier,
		maxPingAge:  time.Minute,
		ping:        time.Minute,
		sweep:       time.Minute,
		stop:        make(chan bool),
	}

	// Check key
	s.Require().Regexp("^leader_\\d+.\\d+.\\d+.\\d+$", leader.Key())

	done := make(chan struct{})
	go func() {
		defer close(done)
		leadErr := leader.Lead(context.Background())
		s.NoError(leadErr)
	}()

	// Should have sent two pings, one on each channel. Notify appends before it
	// signals, so wait for both signals before checking the length.
	<-waitCh
	<-waitCh
	s.Require().Len(notifier.messages(), 2)

	// Should have pulled nodes from the store, and should have also added self.
	s.Require().Equal(map[string]*electiontypes.ClusterNode{
		"one_192.168.50.10": cstore.nodes["one"],
		"two_192.168.50.11": cstore.nodes["two"],
		leader.Key(): {
			Name: leader.address,
			IP:   awb.IP(),
		},
	}, nodesOf(leader))

	// Signal and wait for stop
	leader.stop <- true
	<-done
}

func (s *LeaderSuite) TestLeaderLeadInternal() {
	defer leaktest.Check(s.T())()
	ctx := context.Background()

	channel := s.T().Name()
	// Use a real notifier to send the Ping Request notification.
	realNotifier := &PgxPgNotifier{pool: s.pool}
	// Use a fake notifier to record the Ping Response notification.
	nWait := make(chan bool)
	defer close(nWait)
	fakeNotifier := &dummyNotifier{
		msgs: make([]notification, 0),
		wait: nWait,
	}
	matcher := listener.NewMatcher("MessageType")
	matcher.Register(electiontypes.ClusterMessageTypePingResponse, &electiontypes.ClusterPingResponse{})
	matcher.Register(electiontypes.ClusterMessageTypePing, &electiontypes.ClusterPingRequest{})
	matcher.Register(electiontypes.ClusterMessageTypeNodes, &electiontypes.ClusterNodesRequest{})
	plf := postgrespgx.NewPgxListener(postgrespgx.PgxListenerArgs{
		Name:       channel + "_leader",
		Pool:       s.pool,
		Matcher:    matcher,
		IpReporter: postgrespgx.NewPgxIPReporter(s.pool),
	})
	defer plf.Stop()
	awbStop := make(chan bool)
	awb, err := broadcaster.NewNotificationBroadcaster(plf, awbStop)
	s.Require().NoError(err)
	defer func() {
		awbStop <- true
	}()
	cstore := &fakeStore{}
	loopCh := make(chan bool)
	defer close(loopCh)
	pingCh := make(chan bool)
	defer close(pingCh)
	verifyCh := make(chan chan bool)
	taskHandler := &fakeTaskHandler{
		verify: verifyCh,
	}
	leader := &PgxLeader{
		awb:         awb,
		store:       cstore,
		taskHandler: taskHandler,
		notify:      fakeNotifier,
		chLeader:    "leader",
		chFollower:  "follower",
		address:     "leader",
		nodes: map[string]*electiontypes.ClusterNode{
			"one_192.168.50.11": {
				Name: "one",
				IP:   "192.168.50.11",
			},
			"two_192.168.50.12": {
				Name: "two",
				IP:   "192.168.50.12",
				Ping: time.Now(),
			},
		},
		maxPingAge:         time.Minute,
		loopAwareChTEST:    loopCh,
		pingResponseChTEST: pingCh,
	}

	pingTick := make(chan time.Time)
	sweepTick := make(chan time.Time)
	stop := make(chan bool)
	done := make(chan struct{})
	go func() {
		defer close(done)
		leader.lead(ctx, pingTick, sweepTick, stop)
	}()

	// Should preemptively send a ping
	<-nWait
	<-nWait
	s.Require().Len(fakeNotifier.messages(), 2)
	s.Require().Len(nodesOf(leader), 2)

	// Send a ping
	pingTick <- time.Now()
	<-nWait
	<-nWait
	s.Require().Len(fakeNotifier.messages(), 4)
	s.Require().Len(nodesOf(leader), 2)

	// The leader now reconciles the in-memory map against the store on every
	// sweep (via evaluateHealth), so seed the store with the node that should
	// survive: "one" has a stale ping and is swept; "two" remains and is in the
	// store, so it is neither swept nor pruned.
	cstore.nodes = map[string]*electiontypes.ClusterNode{
		"two": {Name: "two", IP: "192.168.50.12"},
	}

	// Sweep
	wait(loopCh, func() { sweepTick <- time.Now() })
	s.Require().Len(nodesOf(leader), 1)

	// Receive notification
	ping := &electiontypes.ClusterPingResponse{
		ClusterNotification: electiontypes.ClusterNotification{
			GuidVal:     "65db0d7d-8db1-4fa8-bc2a-58fad248507f",
			MessageType: electiontypes.ClusterMessageTypePingResponse,
			SrcAddr:     "follower",
			DstAddr:     "leader",
		},
		IP: "192.168.50.11",
	}
	msgBytes, err := json.Marshal(ping)
	s.Require().NoError(err)
	wait(pingCh, func() {
		err = realNotifier.Notify(ctx, channel+"_leader", msgBytes)
		s.Require().NoError(err)
	})

	// Send a nodes list request
	nodesReq := &electiontypes.ClusterNodesRequest{
		ClusterNotification: electiontypes.ClusterNotification{
			GuidVal:     "65db0d7d-8db1-4fa8-bc2a-58fad248507f",
			MessageType: electiontypes.ClusterMessageTypeNodes,
			SrcAddr:     "follower",
			DstAddr:     "leader",
		},
	}
	msgBytes, err = json.Marshal(nodesReq)
	s.Require().NoError(err)
	notifyDone := make(chan struct{})
	go func() {
		defer close(notifyDone)
		notifyErr := realNotifier.Notify(ctx, channel+"_leader", msgBytes)
		s.NoError(notifyErr)
	}()
	<-nWait
	<-notifyDone
	s.Require().Len(fakeNotifier.messages(), 5)
	// We're not guaranteed on the sort order of the nodes in the response, so simply
	// check for the guid and length.
	s.Require().Regexp("^.+65db0d7d-8db1-4fa8-bc2a-58fad248507f.+$", string(fakeNotifier.messages()[4].msg))
	s.Require().Len(fakeNotifier.messages()[4].msg, 247)

	// Verify health (store matches memory exactly -> healthy)
	cstore.nodes = map[string]*electiontypes.ClusterNode{
		"two":      {Name: "two", IP: "192.168.50.12"},
		"follower": {Name: "follower", IP: "192.168.50.11"},
	}
	vCh := make(chan bool)
	verifyCh <- vCh
	s.Require().True(<-vCh)

	// Verify health (a node left the store -> pruned from memory, still healthy)
	cstore.nodes = map[string]*electiontypes.ClusterNode{
		"follower": {Name: "follower", IP: "192.168.50.11"},
	}
	verifyCh <- vCh
	s.Require().True(<-vCh)
	s.Require().Len(nodesOf(leader), 1)

	// Verify health (store has a node memory lacks -> unhealthy)
	cstore.nodes["three"] = &electiontypes.ClusterNode{Name: "three", IP: "192.168.50.13"}
	verifyCh <- vCh
	s.Require().False(<-vCh)

	// Verify health (store throws error -> unhealthy)
	cstore.err = errors.New("store error")
	verifyCh <- vCh
	s.Require().False(<-vCh)
	cstore.err = nil

	// Stop
	close(stop)

	// Wait for exit
	<-done
}

func (s *LeaderSuite) TestPingNodes() {
	fakeNotifier := FakePgNotifier{}
	leader := &PgxLeader{
		address:    "leader",
		chLeader:   "leader",
		chFollower: "fake",
		notify:     fakeNotifier,
	}
	ctx := context.Background()

	leader.pingNodes(ctx)
	s.False(leader.unsuccessfulPing())

	fakeNotifier.notifyErr = errors.New("internet is down")
	leader.notify = fakeNotifier

	leader.pingNodes(ctx)
	s.True(leader.unsuccessfulPing())
}

func (s *LeaderSuite) TestLeaderPingSelf() {
	defer leaktest.Check(s.T())()
	ctx := context.Background()

	channel := s.T().Name()
	// Use a real notifier to send the Ping Request notification.
	realNotifier := &PgxPgNotifier{pool: s.pool}
	// Use a fake notifier to record the Ping Response notification.
	fakeNotifier := &dummyNotifier{}
	matcher := listener.NewMatcher("MessageType")
	matcher.Register(electiontypes.ClusterMessageTypePingResponse, &electiontypes.ClusterPingResponse{})
	matcher.Register(electiontypes.ClusterMessageTypePing, &electiontypes.ClusterPingRequest{})
	matcher.Register(electiontypes.ClusterMessageTypeNodes, &electiontypes.ClusterNodesNotification{})
	plf := postgrespgx.NewPgxListener(postgrespgx.PgxListenerArgs{
		Name:       channel + "_leader",
		Pool:       s.pool,
		Matcher:    matcher,
		IpReporter: &listener.TestIPReporter{Ip: "192.168.5.11"},
	})
	defer plf.Stop()
	awbStop := make(chan bool)
	awb, err := broadcaster.NewNotificationBroadcaster(plf, awbStop)
	s.Require().NoError(err)
	defer func() {
		awbStop <- true
	}()
	stop := make(chan bool)

	pingCh := make(chan bool)
	defer close(pingCh)

	leader := &PgxLeader{
		awb:                awb,
		notify:             fakeNotifier,
		chLeader:           "leader",
		chFollower:         "follower",
		address:            "leader",
		stop:               stop,
		nodes:              map[string]*electiontypes.ClusterNode{},
		pingResponseChTEST: pingCh,
		taskHandler:        &fakeTaskHandler{},
	}

	// Notified when leader exits
	done := make(chan struct{})
	go func() {
		defer close(done)
		leader.lead(ctx, nil, nil, stop)
	}()

	// Receive notification from self
	msgBytes, err := json.Marshal(&electiontypes.ClusterPingRequest{
		ClusterNotification: electiontypes.ClusterNotification{
			GuidVal:     "65db0d7d-8db1-4fa8-bc2a-58fad248507f",
			MessageType: electiontypes.ClusterMessageTypePing,
			SrcAddr:     "leader",
		},
	})
	s.Require().NoError(err)

	now := time.Now()
	wait(pingCh, func() {
		err = realNotifier.Notify(ctx, channel+"_leader", msgBytes)
		s.Require().NoError(err)
	})
	s.Require().Len(nodesOf(leader), 1)
	node, ok := nodesOf(leader)["leader_192.168.5.11"]
	s.Require().True(ok)
	s.Require().True(node.Ping.After(now))

	// Stop
	close(stop)

	// Wait for exit
	<-done
}

func (s *LeaderSuite) TestLeaderDemotion() {
	defer leaktest.Check(s.T())()
	ctx := context.Background()

	channel := s.T().Name()
	// Use a real notifier to send the Ping Request notification.
	realNotifier := &PgxPgNotifier{pool: s.pool}
	// Use a fake notifier to record the Ping Response notification.
	fakeNotifier := &dummyNotifier{}
	matcher := listener.NewMatcher("MessageType")
	matcher.Register(electiontypes.ClusterMessageTypePingResponse, &electiontypes.ClusterPingResponse{})
	matcher.Register(electiontypes.ClusterMessageTypePing, &electiontypes.ClusterPingRequest{})
	matcher.Register(electiontypes.ClusterMessageTypeNodes, &electiontypes.ClusterNodesNotification{})
	plf := postgrespgx.NewPgxListener(postgrespgx.PgxListenerArgs{
		Name:       channel + "_leader",
		Pool:       s.pool,
		Matcher:    matcher,
		IpReporter: postgrespgx.NewPgxIPReporter(s.pool),
	})
	defer plf.Stop()
	awbStop := make(chan bool)
	awb, err := broadcaster.NewNotificationBroadcaster(plf, awbStop)
	s.Require().NoError(err)
	defer func() {
		awbStop <- true
	}()
	stop := make(chan bool)
	leader := &PgxLeader{
		awb:         awb,
		notify:      fakeNotifier,
		chLeader:    "leader",
		chFollower:  "follower",
		address:     "leader",
		stop:        stop,
		taskHandler: &fakeTaskHandler{},
	}

	// Notified when leader exits
	done := make(chan struct{})
	go func() {
		defer close(done)
		leader.lead(ctx, nil, nil, stop)
	}()

	// Receive notification from another leader. This causes the leader to demote itself.
	msgBytes, err := json.Marshal(&electiontypes.ClusterPingRequest{
		ClusterNotification: electiontypes.ClusterNotification{
			GuidVal:     "65db0d7d-8db1-4fa8-bc2a-58fad248507f",
			MessageType: electiontypes.ClusterMessageTypePing,
			SrcAddr:     "another-leader",
			DstAddr:     "leader",
		},
	})
	s.Require().NoError(err)
	err = realNotifier.Notify(ctx, channel+"_leader", msgBytes)
	s.Require().NoError(err)

	// Wait for exit. Should stop upon self-demotion
	<-done
}

// Waits for the leader loop to advance
func wait(loopCh <-chan bool, do func()) {
	end := make(chan struct{})
	ready := make(chan bool)
	defer close(ready)
	go func() {
		defer close(end)
		for {
			select {
			case <-loopCh:
				return
			case ready <- true:
			}
		}
	}()

	// Wait to ensure we've entered the goroutine loop above,
	<-ready
	// Run the work, and
	do()
	// Wait for the leader loop to advance.
	<-end
}
