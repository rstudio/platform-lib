package pgxelection

// Copyright (C) 2022 by RStudio, PBC

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rselection/electiontypes"
	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/broadcaster"
	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/listener"
	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/listeners/postgrespgx"
)

type FollowerSuite struct {
	suite.Suite

	pool *pgxpool.Pool
}

func TestFollowerSuite(t *testing.T) {
	suite.Run(t, &FollowerSuite{})
}

type fakeBroadcaster struct {
	l  <-chan listener.Notification
	ip string
}

func (f *fakeBroadcaster) Subscribe(dataType uint8) <-chan listener.Notification {
	return f.l
}

func (f *fakeBroadcaster) SubscribeOne(dataType uint8, matcher broadcaster.Matcher) <-chan listener.Notification {
	return f.l
}

func (f *fakeBroadcaster) Unsubscribe(ch <-chan listener.Notification) {
}

func (f *fakeBroadcaster) IP() string {
	return f.ip
}

type addParams struct {
	Item    electiontypes.AssumeLeader
	Address string
}

type fakeQueue struct {
	AddParams []addParams
	PushError error
	Received  chan bool
	Lock      sync.Mutex
}

func generateKey(t time.Time) (key int) {
	t = t.Round(10 * time.Minute)
	key = t.Minute() / 10
	return
}

func (q *fakeQueue) Push(ctx context.Context, w electiontypes.AssumeLeader) error {
	key := generateKey(time.Now())
	address := fmt.Sprintf("AssumeLeader-%d", key)
	q.Lock.Lock()
	defer q.Lock.Unlock()
	q.AddParams = append(q.AddParams, addParams{w, address})
	if q.Received != nil {
		q.Received <- true
		q.Received = nil
	}
	return q.PushError
}

// params returns a copy of AddParams. The follower calls Push from other
// goroutines, so read AddParams only under the lock.
func (q *fakeQueue) params() []addParams {
	q.Lock.Lock()
	defer q.Lock.Unlock()
	return append([]addParams(nil), q.AddParams...)
}

func (s *FollowerSuite) SetupSuite() {
	if testing.Short() {
		s.T().Skip("FollowerSuite only runs on Postgres")
	}

	var err error
	s.pool, err = EphemeralPgxPool("postgres")
	s.Require().NoError(err)
}

func (s *FollowerSuite) TearDownSuite() {
	if testing.Short() {
		s.T().Skip("FollowerSuite only runs on Postgres")
	}

	s.pool.Close()
}

type notification struct {
	ch  string
	msg []byte
}

type dummyNotifier struct {
	mutex sync.Mutex
	msgs  []notification
	wait  chan bool
}

// messages returns a copy of msgs. The leader and follower call Notify from
// other goroutines, so read msgs only under the mutex.
func (d *dummyNotifier) messages() []notification {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return append([]notification(nil), d.msgs...)
}

func (d *dummyNotifier) Notify(ctx context.Context, channel string, msgBytes []byte) error {
	d.mutex.Lock()
	d.msgs = append(d.msgs, notification{
		ch:  channel,
		msg: msgBytes,
	})
	d.mutex.Unlock()
	if d.wait != nil {
		d.wait <- true
	}
	return nil
}

func (s *FollowerSuite) TestFollowNotify() {
	defer leaktest.Check(s.T())()
	ctx := context.Background()

	channel := s.T().Name()
	q := &fakeQueue{}
	stop := make(chan bool)
	// Use a real notifier to send the Ping Request notification.
	realNotifier := &PgxPgNotifier{pool: s.pool}
	chWait := make(chan bool)
	defer close(chWait)
	// Use a fake notifier to record the Ping Response notification.
	fakeNotifier := &dummyNotifier{
		msgs: make([]notification, 0),
		wait: chWait,
	}
	matcher := listener.NewMatcher("MessageType")
	matcher.Register(electiontypes.ClusterMessageTypePing, &electiontypes.ClusterPingRequest{})
	plf := postgrespgx.NewPgxListener(postgrespgx.PgxListenerArgs{
		Name:       channel + "_follower",
		Pool:       s.pool,
		Matcher:    matcher,
		IpReporter: postgrespgx.NewPgxIPReporter(s.pool),
	})
	defer plf.Stop()
	awb, err := broadcaster.NewNotificationBroadcaster(plf, stop)
	s.Require().NoError(err)
	defer func() {
		stop <- true
	}()
	follower := &PgxFollower{
		queue:    q,
		awb:      awb,
		notify:   fakeNotifier,
		chLeader: s.T().Name() + "_leader",
		address:  "follower-a",
		stop:     make(chan bool),
		timeout:  time.Minute,
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		follower.Follow(ctx)
	}()

	// Send a ping
	ping := &electiontypes.ClusterPingRequest{
		ClusterNotification: electiontypes.ClusterNotification{
			GuidVal:     "65db0d7d-8db1-4fa8-bc2a-58fad248507f",
			MessageType: electiontypes.ClusterMessageTypePing,
			SrcAddr:     "leader",
		},
	}
	msgBytes, err := json.Marshal(ping)
	s.Require().NoError(err)
	err = realNotifier.Notify(ctx, channel+"_follower", msgBytes)
	s.Require().NoError(err)

	// Wait for notification to be handled
	<-chWait

	// Signal and wait for stop
	follower.stop <- true
	<-done

	// Check for recorded ping response. The follower should have
	// received a ping request and responded with a ping response.
	s.Require().Len(fakeNotifier.messages(), 1)
	s.Require().Equal(channel+"_leader", fakeNotifier.messages()[0].ch)
	s.Require().Regexp(`^{"GuidVal":".+","MessageType":250,"SrcAddr":"follower-a","DstAddr":"leader","IP":".+"}$`, string(fakeNotifier.messages()[0].msg))
}

func (s *FollowerSuite) TestFollowPromote() {
	defer leaktest.Check(s.T())()

	channel := s.T().Name()
	q := &fakeQueue{}
	stop := make(chan bool)
	// Use a fake notifier to record the Ping Response notification.
	fakeNotifier := &dummyNotifier{
		msgs: make([]notification, 0),
	}
	matcher := listener.NewMatcher("MessageType")
	matcher.Register(electiontypes.ClusterMessageTypePing, &electiontypes.ClusterPingRequest{})
	plf := postgrespgx.NewPgxListener(postgrespgx.PgxListenerArgs{
		Name:       channel + "_follower",
		Pool:       s.pool,
		Matcher:    matcher,
		IpReporter: postgrespgx.NewPgxIPReporter(s.pool),
	})
	defer plf.Stop()
	awb, err := broadcaster.NewNotificationBroadcaster(plf, stop)
	s.Require().NoError(err)
	defer func() {
		stop <- true
	}()
	follower := &PgxFollower{
		queue:    q,
		awb:      awb,
		notify:   fakeNotifier,
		chLeader: s.T().Name() + "_leader",
		address:  "follower-a",
		stop:     make(chan bool),
		timeout:  time.Minute,
		promote:  make(chan bool),
	}

	done := make(chan struct{})
	var result FollowResult
	go func() {
		defer close(done)
		result = follower.Follow(context.Background())
	}()

	// Request promotion
	follower.Promote()
	<-done

	s.Require().Equal(FollowResultPromote, result)
}

func (s *FollowerSuite) TestFollowRequestLeader() {
	defer leaktest.Check(s.T())()

	channel := s.T().Name()
	received := make(chan bool)
	defer close(received)
	q := &fakeQueue{
		Received: received,
	}
	stop := make(chan bool)
	matcher := listener.NewMatcher("MessageType")
	matcher.Register(electiontypes.ClusterMessageTypePing, &electiontypes.ClusterPingRequest{})
	plf := postgrespgx.NewPgxListener(postgrespgx.PgxListenerArgs{
		Name:       channel + "_follower",
		Pool:       s.pool,
		Matcher:    matcher,
		IpReporter: postgrespgx.NewPgxIPReporter(s.pool),
	})
	defer plf.Stop()
	awb, err := broadcaster.NewNotificationBroadcaster(plf, stop)
	s.Require().NoError(err)
	defer func() {
		stop <- true
	}()
	follower := &PgxFollower{
		queue:    q,
		awb:      awb,
		chLeader: s.T().Name() + "_leader",
		address:  "follower-a",
		stop:     make(chan bool),
		timeout:  time.Nanosecond,
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		follower.Follow(context.Background())
	}()

	// Wait for work to be pushed into the queue.
	<-q.Received

	// Signal and wait for stop
	follower.stop <- true
	<-done

	// Check for recorded AssumeLeader work in the queue. There should be
	// at least one, but likely more than one due to the short timeout.
	s.Require().True(len(q.params()) > 0)
	s.Require().Regexp("^AssumeLeader-[0-5]$", q.params()[0].Address)
	s.Require().Equal(electiontypes.AssumeLeader{
		SrcAddr: "follower-a",
	}, q.params()[0].Item)
}

func (s *FollowerSuite) TestHandleNotify() {
	defer leaktest.Check(s.T())()

	notifier := &dummyNotifier{
		msgs: make([]notification, 0),
	}
	awb := &fakeBroadcaster{ip: "192.168.5.11"}
	follower := &PgxFollower{
		notify:   notifier,
		chLeader: s.T().Name() + "_leader",
		address:  "follower-a",
		awb:      awb,
	}
	follower.handleNotify(context.Background(), &electiontypes.ClusterPingRequest{
		ClusterNotification: electiontypes.ClusterNotification{
			GuidVal:     "65db0d7d-8db1-4fa8-bc2a-58fad248507f",
			MessageType: electiontypes.ClusterMessageTypePing,
			SrcAddr:     "leader",
			DstAddr:     "follower",
		},
	})
	s.Require().Len(notifier.messages(), 1)
	s.Require().Equal(follower.chLeader, notifier.messages()[0].ch)
	s.Require().Regexp(`^{"GuidVal":".+","MessageType":250,"SrcAddr":"follower-a","DstAddr":"leader","IP":"192.168.5.11"}$`, string(notifier.messages()[0].msg))
}

func (s *FollowerSuite) TestRequestLeader() {
	defer leaktest.Check(s.T())()

	q := &fakeQueue{}
	follower := &PgxFollower{
		queue:   q,
		address: "follower-a",
	}

	follower.requestLeader(context.Background())
	s.Require().Len(q.params(), 1)
	s.Require().Regexp("^AssumeLeader-[0-5]$", q.params()[0].Address)
	s.Require().Equal(electiontypes.AssumeLeader{
		SrcAddr: "follower-a",
	}, q.params()[0].Item)
}

func EphemeralPgxPool(dbname string) (*pgxpool.Pool, error) {
	connectionString := fmt.Sprintf("postgres://admin:password@postgres/%s?sslmode=disable", dbname)
	config, err := pgxpool.ParseConfig(connectionString)
	if err != nil {
		return nil, err
	}

	config.MaxConns = int32(10)

	return pgxpool.NewWithConfig(context.Background(), config)
}
