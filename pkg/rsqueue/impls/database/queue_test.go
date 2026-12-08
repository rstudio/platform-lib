package database

// Copyright (C) 2022 by RStudio, PBC

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/google/uuid"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/broadcaster"
	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/listener"
	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/listeners/local"
	agenttypes "github.com/rstudio/platform-lib/v4/pkg/rsqueue/agent/types"
	"github.com/rstudio/platform-lib/v4/pkg/rsqueue/permit"
	"github.com/rstudio/platform-lib/v4/pkg/rsqueue/queue"
)

type QueueSuite struct {
	suite.Suite

	store *QueueTestStore
}

func TestQueueSuite(t *testing.T) {
	suite.Run(t, &QueueSuite{})
}

func (s *QueueSuite) SetupSuite() {
	s.store = &QueueTestStore{}
}

func (s *QueueSuite) SetupTest() {
	s.store.err = nil
	s.store.hasAddress = true
	s.store.resetPoll()
}

type fakeMetrics struct {
	count int
}

func (f *fakeMetrics) QueueNotificationMiss(name, address string) {
	f.count++
}

type QueueTestStore struct {
	llf *local.ListenerProvider
	err error
	// The poll goroutine of PollAddress reads and changes polled, poll and
	// pollErr while the test changes them. Use the methods below, which hold
	// pollMutex.
	pollMutex      sync.Mutex
	polled         int
	poll           bool
	pollErr        error
	hasAddress     bool
	hasAddressErr  error
	enabled        []uint64
	permitsCalled  int
	permits        []queue.QueuePermit
	permitsErr     error
	permitsDeleted int
	permitDelete   error
	peek           []queue.QueueWork
	peekErr        error
}

func (s *QueueTestStore) BeginTransactionQueue(ctx context.Context, description string) (queue.QueueStore, error) {
	return s, nil
}

func (s *QueueTestStore) CompleteTransaction(err *error) {}

func (s *QueueTestStore) QueuePermits(ctx context.Context, name string) ([]queue.QueuePermit, error) {
	s.permitsCalled++
	return s.permits, s.permitsErr
}

func (s *QueueTestStore) QueuePermitDelete(ctx context.Context, permitID permit.Permit) error {
	if s.permitDelete == nil {
		s.permitsDeleted++
	}
	return s.permitDelete
}

func (s *QueueTestStore) QueuePeek(ctx context.Context, types ...uint64) (results []queue.QueueWork, err error) {
	return s.peek, s.peekErr
}

func (s *QueueTestStore) QueuePush(ctx context.Context, name string, groupId sql.NullInt64, priority, workType uint64, work interface{}, carrier []byte) error {
	return s.err
}

func (s *QueueTestStore) QueuePushAddressed(ctx context.Context, name string, groupId sql.NullInt64, priority, workType uint64, address string, work interface{}, carrier []byte) error {
	return s.err
}

func (s *QueueTestStore) QueuePop(ctx context.Context, name string, maxPriority uint64, types []uint64) (*queue.QueueWork, error) {
	// Simulate returning results on for maxPriority > 1
	if s.err == nil {
		s.enabled = types
	}
	if maxPriority > 1 && s.err == nil {
		return &queue.QueueWork{Permit: permit.Permit(34)}, nil
	} else if s.err == nil {
		return nil, sql.ErrNoRows
	}
	return nil, s.err
}

func (s *QueueTestStore) IsQueueAddressInProgress(ctx context.Context, address string) (bool, error) {
	return s.hasAddress, s.hasAddressErr
}

func (s *QueueTestStore) IsQueueAddressComplete(ctx context.Context, address string) (bool, error) {
	s.pollMutex.Lock()
	defer s.pollMutex.Unlock()
	s.polled++
	return s.poll, s.pollErr
}

func (s *QueueTestStore) setPoll(poll bool, pollErr error) {
	s.pollMutex.Lock()
	defer s.pollMutex.Unlock()
	s.poll = poll
	s.pollErr = pollErr
}

func (s *QueueTestStore) polledCount() int {
	s.pollMutex.Lock()
	defer s.pollMutex.Unlock()
	return s.polled
}

func (s *QueueTestStore) resetPoll() {
	s.pollMutex.Lock()
	defer s.pollMutex.Unlock()
	s.polled = 0
	s.poll = false
	s.pollErr = nil
}

func (s *QueueTestStore) NotifyExtend(ctx context.Context, permit uint64) error {
	return s.err
}

func (s *QueueTestStore) QueueDelete(ctx context.Context, permit permit.Permit) error {
	return s.err
}

func (s *QueueTestStore) QueueAddressedComplete(ctx context.Context, address string, failure error) error {
	return s.err
}

func (s *QueueTestStore) GetLocalListenerProvider() *local.ListenerProvider {
	if s.llf != nil {
		return s.llf
	} else {
		return local.NewListenerProvider(local.ListenerProviderArgs{})
	}
}

type FakeWork struct{}

func (*FakeWork) Type() uint64 {
	return 0
}

type fakeChunkNotification struct {
	address string
}

func (f *fakeChunkNotification) Type() uint8 {
	return 0
}

func (f *fakeChunkNotification) Guid() string {
	return ""
}

type fakeMatcher struct{}

func (f *fakeMatcher) Match(n listener.Notification, address string) bool {
	if cn, ok := n.(*fakeChunkNotification); ok {
		return cn.address == address
	}
	return false
}

type fakeCarrierFactory struct{}

func (f *fakeCarrierFactory) GetCarrier(label, queueName, address string, priority, workType uint64, group int64) []byte {
	return []byte{}
}

type fakeWrapper struct{}

func (f *fakeWrapper) Start(ctx context.Context, work *queue.QueueWork) (context.Context, interface{}, error) {
	return ctx, nil, nil
}

func (f *fakeWrapper) Enqueue(ctx context.Context, queueName string, work queue.Work, err error) error {
	return nil
}

func (f *fakeWrapper) Dequeue(ctx context.Context, queueName string, work queue.Work, err error) error {
	return nil
}

func (f *fakeWrapper) Finish(data interface{}) {
}

func (s *QueueSuite) TestNewQueue() {
	msgs := make(chan listener.Notification)
	stop := make(chan bool)
	cf := &fakeCarrierFactory{}

	q, err := NewDatabaseQueue(DatabaseQueueConfig{
		QueueName:              "test",
		NotifyTypeWorkReady:    1,
		NotifyTypeWorkComplete: 2,
		NotifyTypeChunk:        3,
		ChunkMatcher:           &fakeMatcher{},
		CarrierFactory:         cf,
		QueueStore:             s.store,
		QueueMsgsChan:          msgs,
		WorkMsgsChan:           msgs,
		ChunkMsgsChan:          msgs,
		StopChan:               stop,
		JobLifecycleWrapper:    &fakeWrapper{},
	})
	s.Require().NoError(err)
	// Stop the broadcast goroutine, so that it does not leak into later tests.
	defer func() {
		stop <- true
	}()

	var typeQueue queue.Queue
	typeQueue = q
	_ = typeQueue
}

func (s *QueueSuite) TestRecord() {
	q := &DatabaseQueue{
		store:   s.store,
		wrapper: &fakeWrapper{},
	}
	ctx := context.Background()

	err := q.RecordFailure(ctx, "abc", errors.New("test"))
	s.Require().NoError(err)
	err = q.RecordFailure(ctx, "abc", nil)
	s.Require().NoError(err)
}

func (s *QueueSuite) TestRecordErrs() {
	s.store.err = errors.New("kaboom!")
	q := &DatabaseQueue{
		store:   s.store,
		wrapper: &fakeWrapper{},
	}
	err := q.RecordFailure(context.Background(), "abc", errors.New("test"))
	s.Require().Error(err)
}

func (s *QueueSuite) TestPush() {
	q := &DatabaseQueue{
		store:          s.store,
		carrierFactory: &fakeCarrierFactory{},
		wrapper:        &fakeWrapper{},
	}
	err := q.Push(context.Background(), 9, 0, &FakeWork{})
	s.Require().NoError(err)
}

func (s *QueueSuite) TestPeek() {
	peek := []queue.QueueWork{
		{
			Address:  "abc",
			WorkType: 5,
		},
		{
			Address:  "def",
			WorkType: 5,
		},
	}
	cstore := &QueueTestStore{
		peek:    peek,
		peekErr: errors.New("peek error"),
	}
	q := &DatabaseQueue{
		store:   cstore,
		wrapper: &fakeWrapper{},
	}
	ctx := context.Background()

	// Error in store
	_, err := q.Peek(ctx, func(work *queue.QueueWork) (bool, error) { return true, nil }, 5)
	s.Require().EqualError(err, "peek error")

	// Error in filter
	cstore.peekErr = nil
	_, err = q.Peek(ctx, func(work *queue.QueueWork) (bool, error) {
		return false, errors.New("filter error")
	}, 5)
	s.Require().EqualError(err, "filter error")

	// Ok with filter
	results, err := q.Peek(ctx, func(work *queue.QueueWork) (bool, error) {
		return work.Address == "abc", nil
	}, 5)
	s.Require().NoError(err)
	s.Require().Equal([]queue.QueueWork{
		{
			Address:  "abc",
			WorkType: 5,
		},
	}, results)
}

type FakeJob struct {
	// The job's runtime in ms
	Runtime int    `json:"runtime"`
	Tag     uint64 `json:"tag"`
}

func (*FakeJob) Type() uint64 {
	return 0
}

func (s *QueueSuite) TestGetAvailable() {
	q := &DatabaseQueue{
		store:   s.store,
		wrapper: &fakeWrapper{},
	}
	enabled := &queue.DefaultQueueSupportedTypes{}
	enabled.SetEnabled(3, true)
	enabled.SetEnabled(4, true)
	stop := make(chan bool)
	queueWork, err := q.Get(context.Background(), 2, make(chan uint64), enabled, stop)
	s.Require().NoError(err)
	s.Equal(permit.Permit(34), queueWork.Permit)
	s.ElementsMatch([]uint64{3, 4}, s.store.enabled)
}

func (s *QueueSuite) TestGetWait() {
	q := &DatabaseQueue{
		store:       s.store,
		subscribe:   make(chan broadcaster.Subscription),
		unsubscribe: make(chan (<-chan listener.Notification)),
		wrapper:     &fakeWrapper{},

		notifyTypeWorkReady: 9,
	}
	maxPriorityChan := make(chan uint64)
	changePriority := make(chan bool)
	priorityChanged := false

	queueMsgs := make(chan listener.Notification)
	workMsgs := make(chan listener.Notification)
	chunkMsgs := make(chan listener.Notification)
	defer close(queueMsgs)
	defer close(workMsgs)
	defer close(chunkMsgs)

	stopper := make(chan bool)
	defer func() { stopper <- true }()
	go q.broadcast(stopper, queueMsgs, workMsgs, chunkMsgs)

	// Allows us to change the priority at a later time
	changeComplete := make(chan struct{})
	go func() {
		<-changePriority
		maxPriorityChan <- uint64(2)
		close(changeComplete)
	}()

	// Blocks on `q.Get` until the maxPriority is bumped
	// to at least 2.
	done := make(chan bool)
	go func() {
		enabled := &queue.DefaultQueueSupportedTypes{}
		stop := make(chan bool)
		queueWork, err := q.Get(context.Background(), 1, maxPriorityChan, enabled, stop)
		s.True(priorityChanged)
		s.Require().NoError(err)
		s.Equal(permit.Permit(34), queueWork.Permit)
		done <- true
	}()

	// Signal that work is ready (but priority constraints are not yet met
	queueMsgs <- &listener.GenericNotification{
		NotifyGuid: uuid.New().String(),
		NotifyType: 9,
	}

	// Signal to change priority
	priorityChanged = true
	changePriority <- true
	//
	// Wait for completion
	<-changeComplete

	// Block until done, with a 5 second timeout
	var timeout error
	go func() {
		time.Sleep(5 * time.Second)
		timeout = errors.New("test timeout")
		done <- true
	}()
	<-done
	s.Require().Nil(timeout)
}

// racePopStore simulates a push that commits while a pop is running: pop number
// pushOnPop makes work available and sends work-ready, but still returns no rows.
type racePopStore struct {
	*QueueTestStore
	queueMsgs chan listener.Notification
	workMsgs  chan listener.Notification
	pushOnPop int
	pops      int
	available bool
}

func (s *racePopStore) QueuePop(ctx context.Context, name string, maxPriority uint64, types []uint64) (*queue.QueueWork, error) {
	s.pops++
	if s.available {
		return &queue.QueueWork{Permit: permit.Permit(34)}, nil
	}
	if s.pops == s.pushOnPop {
		s.available = true
		s.queueMsgs <- &listener.GenericNotification{NotifyGuid: uuid.New().String(), NotifyType: 9}
		// Unrelated message; the send only completes once the broadcaster is free again.
		s.workMsgs <- &listener.GenericNotification{NotifyGuid: uuid.New().String(), NotifyType: 10}
	}
	return nil, sql.ErrNoRows
}

func (s *QueueSuite) getWithPushDuringPop(pushOnPop int) {
	queueMsgs := make(chan listener.Notification)
	workMsgs := make(chan listener.Notification)
	chunkMsgs := make(chan listener.Notification)
	store := &racePopStore{
		QueueTestStore: &QueueTestStore{},
		queueMsgs:      queueMsgs,
		workMsgs:       workMsgs,
		pushOnPop:      pushOnPop,
	}
	stopper := make(chan bool)
	q := &DatabaseQueue{
		store:       store,
		subscribe:   make(chan broadcaster.Subscription),
		unsubscribe: make(chan (<-chan listener.Notification)),
		stopChan:    stopper,
		wrapper:     &fakeWrapper{},

		notifyTypeWorkReady: 9,
	}

	// Don't hang the suite if the broadcaster is stuck.
	defer func() {
		select {
		case stopper <- true:
		case <-time.After(time.Second):
		}
	}()
	go q.broadcast(stopper, queueMsgs, workMsgs, chunkMsgs)

	type result struct {
		work *queue.QueueWork
		err  error
	}
	done := make(chan result, 1)
	stop := make(chan bool)
	go func() {
		work, err := q.Get(context.Background(), 1, make(chan uint64), &queue.DefaultQueueSupportedTypes{}, stop)
		done <- result{work, err}
	}()

	select {
	case r := <-done:
		s.Require().NoError(r.err)
		s.Equal(permit.Permit(34), r.work.Permit)
	case <-time.After(time.Second):
		close(stop)
		s.T().Fatalf("Get did not return work pushed during pop %d", pushOnPop)
	}
}

// TestGetPushDuringFirstPop covers a push that lands during the first pop,
// before Get has subscribed.
func (s *QueueSuite) TestGetPushDuringFirstPop() {
	s.getWithPushDuringPop(1)
}

// TestGetPushDuringSubscribedPop covers a push that lands during a pop made while
// subscribed. The notification must be latched without blocking the broadcaster.
func (s *QueueSuite) TestGetPushDuringSubscribedPop() {
	s.getWithPushDuringPop(2)
}

func (s *QueueSuite) TestExtend() {
	q := &DatabaseQueue{
		store:   s.store,
		wrapper: &fakeWrapper{},
	}
	err := q.Extend(context.Background(), permit.Permit(9))
	s.Require().NoError(err)
}

func (s *QueueSuite) TestDelete() {
	q := &DatabaseQueue{
		store:   s.store,
		wrapper: &fakeWrapper{},
	}
	err := q.Delete(context.Background(), permit.Permit(9))
	s.Require().NoError(err)
}

func (s *QueueSuite) TestPushErrs() {
	s.store.err = errors.New("push error")
	q := &DatabaseQueue{
		store:          s.store,
		carrierFactory: &fakeCarrierFactory{},
		wrapper:        &fakeWrapper{},
	}
	err := q.Push(context.Background(), 9, 0, &FakeWork{})
	s.Require().EqualError(err, "push error")
}

func (s *QueueSuite) TestGetErrs() {
	s.store.err = errors.New("Kaboom!")
	q := &DatabaseQueue{
		store:   s.store,
		wrapper: &fakeWrapper{},
	}
	enabled := &queue.DefaultQueueSupportedTypes{}
	stop := make(chan bool)
	queueWork, err := q.Get(context.Background(), 0, make(chan uint64), enabled, stop)
	s.Require().Error(err)
	s.Nil(queueWork)
}

func (s *QueueSuite) TestExtendErrs() {
	s.store.err = errors.New("Kaboom!")
	q := &DatabaseQueue{
		store:   s.store,
		wrapper: &fakeWrapper{},
	}
	err := q.Extend(context.Background(), permit.Permit(9))
	s.Require().Error(err)
}

func (s *QueueSuite) TestDeleteErrs() {
	s.store.err = errors.New("Kaboom!")
	q := &DatabaseQueue{
		store:   s.store,
		wrapper: &fakeWrapper{},
	}
	err := q.Delete(context.Background(), permit.Permit(9))
	s.Require().Error(err)
}

func (s *QueueSuite) TestPollErr() {
	defer leaktest.Check(s.T())()

	s.store.setPoll(false, errors.New("horrible error"))
	q := &DatabaseQueue{
		store:               s.store,
		addressPollInterval: time.Millisecond * 5,
		subscribe:           make(chan broadcaster.Subscription),
		unsubscribe:         make(chan (<-chan listener.Notification)),
		wrapper:             &fakeWrapper{},
	}

	queueMsgs := make(chan listener.Notification)
	workMsgs := make(chan listener.Notification)
	chunkMsgs := make(chan listener.Notification)
	defer close(queueMsgs)
	defer close(workMsgs)
	defer close(chunkMsgs)

	stopper := make(chan bool)
	defer func() { stopper <- true }()
	go q.broadcast(stopper, queueMsgs, workMsgs, chunkMsgs)

	errCh := q.PollAddress(context.Background(), "something")

	err := <-errCh
	s.EqualError(err, "horrible error")

	<-errCh
	s.Require().Equal(1, s.store.polledCount())
}

// TestPollErrAbandonedReceiver reproduces the goroutine leak from
// rstudio/package-manager#19008: when the caller stops receiving from the
// channel returned by PollAddress (e.g. its request context is canceled), the
// poll goroutine must still be able to complete and exit rather than parking
// forever on a send that no one will receive. Here we call PollAddress and
// never read from errCh; leaktest.Check then asserts the poll goroutine has
// exited. With an unbuffered errCh the goroutine blocks on `errCh <- err` and
// this fails; with a buffered errCh it sends, closes, and returns.
func (s *QueueSuite) TestPollErrAbandonedReceiver() {
	defer leaktest.Check(s.T())()

	s.store.setPoll(false, errors.New("horrible error"))
	q := &DatabaseQueue{
		store:               s.store,
		addressPollInterval: time.Millisecond * 5,
		subscribe:           make(chan broadcaster.Subscription),
		unsubscribe:         make(chan (<-chan listener.Notification)),
		wrapper:             &fakeWrapper{},
	}

	queueMsgs := make(chan listener.Notification)
	workMsgs := make(chan listener.Notification)
	chunkMsgs := make(chan listener.Notification)
	defer close(queueMsgs)
	defer close(workMsgs)
	defer close(chunkMsgs)

	stopper := make(chan bool)
	defer func() { stopper <- true }()
	go q.broadcast(stopper, queueMsgs, workMsgs, chunkMsgs)

	// Start polling but never receive from the returned channel, simulating a
	// caller that gave up (context canceled). The poll goroutine hits the error
	// path and must not leak.
	_ = q.PollAddress(context.Background(), "something")
}

func (s *QueueSuite) TestPollLockErr() {
	defer leaktest.Check(s.T())()

	s.store.setPoll(false, errors.New("database is locked"))
	q := &DatabaseQueue{
		store:               s.store,
		addressPollInterval: time.Millisecond * 5,
		subscribe:           make(chan broadcaster.Subscription),
		unsubscribe:         make(chan (<-chan listener.Notification)),
		wrapper:             &fakeWrapper{},
	}

	queueMsgs := make(chan listener.Notification)
	workMsgs := make(chan listener.Notification)
	chunkMsgs := make(chan listener.Notification)
	defer close(queueMsgs)
	defer close(workMsgs)
	defer close(chunkMsgs)

	stopper := make(chan bool)
	defer func() { stopper <- true }()
	go q.broadcast(stopper, queueMsgs, workMsgs, chunkMsgs)

	errCh := q.PollAddress(context.Background(), "something")

	go func() {
		time.Sleep(time.Millisecond * 30)
		s.store.setPoll(true, nil)
	}()

	err := <-errCh
	s.Require().NoError(err)
	s.Require().Greater(s.store.polledCount(), 1)
}

func (s *QueueSuite) TestPollTickOk() {
	defer leaktest.Check(s.T())()

	s.store.setPoll(false, nil)
	fm := &fakeMetrics{}
	q := &DatabaseQueue{
		store:               s.store,
		addressPollInterval: time.Millisecond * 50,
		subscribe:           make(chan broadcaster.Subscription),
		unsubscribe:         make(chan (<-chan listener.Notification)),
		wrapper:             &fakeWrapper{},
		metrics:             fm,
	}

	queueMsgs := make(chan listener.Notification)
	workMsgs := make(chan listener.Notification)
	chunkMsgs := make(chan listener.Notification)
	defer close(queueMsgs)
	defer close(workMsgs)
	defer close(chunkMsgs)

	stopper := make(chan bool)
	defer func() { stopper <- true }()
	go q.broadcast(stopper, queueMsgs, workMsgs, chunkMsgs)

	errCh := q.PollAddress(context.Background(), "something")

	go func() {
		time.Sleep(time.Millisecond * 30)
		s.store.setPoll(true, nil)
	}()

	<-errCh
	s.Require().Greater(s.store.polledCount(), 1)
	s.Require().Equal(1, fm.count)
}

func (s *QueueSuite) TestPollNotifyOk() {
	defer leaktest.Check(s.T())()

	cstore := &QueueTestStore{}
	q := &DatabaseQueue{
		store:               cstore,
		addressPollInterval: time.Hour,
		subscribe:           make(chan broadcaster.Subscription),
		unsubscribe:         make(chan (<-chan listener.Notification)),
		wrapper:             &fakeWrapper{},

		notifyTypeWorkReady:    9,
		notifyTypeWorkComplete: 10,
		notifyTypeChunk:        11,
		chunkMatcher:           &fakeMatcher{},
	}

	queueMsgs := make(chan listener.Notification)
	workMsgs := make(chan listener.Notification)
	chunkMsgs := make(chan listener.Notification)
	defer close(queueMsgs)
	defer close(workMsgs)
	defer close(chunkMsgs)

	stopper := make(chan bool)
	defer func() { stopper <- true }()
	go q.broadcast(stopper, queueMsgs, workMsgs, chunkMsgs)

	errCh := q.PollAddress(context.Background(), "something")

	time.Sleep(10 * time.Millisecond)

	// This should not initiate a poll, since the address doesn't match
	workMsgs <- agenttypes.NewWorkCompleteNotification("nothing", 10)
	// This should initiate a poll
	workMsgs <- agenttypes.NewWorkCompleteNotification("something", 10)

	// Now the work is done
	// Sleep a bit to prevent a race when setting store.poll = true
	time.Sleep(100 * time.Millisecond)
	cstore.setPoll(true, nil)
	workMsgs <- agenttypes.NewWorkCompleteNotification("something", 10)

	<-errCh
	s.Require().Equal(3, cstore.polledCount())
}

func (s *QueueSuite) TestPollNotifyChunkOk() {
	defer leaktest.Check(s.T())()

	cstore := &QueueTestStore{}
	q := &DatabaseQueue{
		store:               cstore,
		addressPollInterval: time.Hour,
		subscribe:           make(chan broadcaster.Subscription),
		unsubscribe:         make(chan (<-chan listener.Notification)),
		wrapper:             &fakeWrapper{},
		chunkMatcher:        &fakeMatcher{},
	}

	queueMsgs := make(chan listener.Notification)
	workMsgs := make(chan listener.Notification)
	chunkMsgs := make(chan listener.Notification)
	defer close(queueMsgs)
	defer close(workMsgs)
	defer close(chunkMsgs)

	stopper := make(chan bool)
	defer func() { stopper <- true }()
	go q.broadcast(stopper, queueMsgs, workMsgs, chunkMsgs)

	errCh := q.PollAddress(context.Background(), "something")

	time.Sleep(10 * time.Millisecond)

	// This should not initiate a poll, since the address doesn't match
	chunkMsgs <- &fakeChunkNotification{address: "nothing"}

	// A chunk notification with a matching address should result in
	// closing errCh and returning since at least one chunk is now available
	// and any consumers can start reading.
	chunkMsgs <- &fakeChunkNotification{address: "something"}

	<-errCh
	s.Require().Equal(1, cstore.polledCount())
}

func (s *QueueSuite) TestHasAddressError() {
	cstore := &QueueTestStore{
		hasAddressErr: errors.New("check address error"),
	}
	q := &DatabaseQueue{
		store:   cstore,
		wrapper: &fakeWrapper{},
	}
	_, err := q.IsAddressInQueue(context.Background(), "something")
	s.Require().EqualError(err, "check address error")
}

func (s *QueueSuite) TestHasAddressOk() {
	cstore := &QueueTestStore{
		hasAddress: true,
	}
	q := &DatabaseQueue{
		store:   cstore,
		wrapper: &fakeWrapper{},
	}
	has, err := q.IsAddressInQueue(context.Background(), "something")
	s.Require().NoError(err)
	s.Require().True(has)
}

// TestUnsubscribeAfterStop verifies that Unsubscribe does not block when called
// after the queue's internal broadcaster has stopped. This was a bug where the
// send to the unsubscribe channel would block forever if the broadcast loop had
// exited.
func (s *QueueSuite) TestUnsubscribeAfterStop() {
	defer leaktest.Check(s.T())()

	msgs := make(chan listener.Notification)
	stop := make(chan bool)
	cf := &fakeCarrierFactory{}

	qi, err := NewDatabaseQueue(DatabaseQueueConfig{
		QueueName:              "test",
		NotifyTypeWorkReady:    1,
		NotifyTypeWorkComplete: 2,
		NotifyTypeChunk:        3,
		ChunkMatcher:           &fakeMatcher{},
		CarrierFactory:         cf,
		QueueStore:             s.store,
		QueueMsgsChan:          msgs,
		WorkMsgsChan:           msgs,
		ChunkMsgsChan:          msgs,
		StopChan:               stop,
		JobLifecycleWrapper:    &fakeWrapper{},
	})
	s.Require().NoError(err)

	// Type assert to get access to SubscribeOne/Unsubscribe methods
	q := qi.(*DatabaseQueue)

	// Subscribe to get a channel (using SubscribeOne with a matcher that accepts anything)
	ch := q.SubscribeOne(1, func(n listener.Notification) bool { return true })

	// Stop the queue's internal broadcaster by signaling the stop channel
	stop <- true

	// Wait for the broadcaster to fully stop (stop channel is closed on exit)
	<-stop

	// Now call Unsubscribe after the broadcaster has stopped.
	// This should NOT block - it should return immediately.
	done := make(chan struct{})
	go func() {
		q.Unsubscribe(ch)
		close(done)
	}()

	// If Unsubscribe blocks, this will timeout
	select {
	case <-done:
		// Success - Unsubscribe returned
	case <-time.After(time.Second):
		s.T().Fatal("Unsubscribe blocked after queue broadcaster stopped")
	}
}

// TestSubscribeOneAfterStop verifies that SubscribeOne does not block when called
// after the queue's internal broadcaster has stopped, returns nil, and that
// calling Unsubscribe on the nil channel does not leak goroutines.
func (s *QueueSuite) TestSubscribeOneAfterStop() {
	defer leaktest.Check(s.T())()

	msgs := make(chan listener.Notification)
	stop := make(chan bool)
	cf := &fakeCarrierFactory{}

	qi, err := NewDatabaseQueue(DatabaseQueueConfig{
		QueueName:              "test",
		NotifyTypeWorkReady:    1,
		NotifyTypeWorkComplete: 2,
		NotifyTypeChunk:        3,
		ChunkMatcher:           &fakeMatcher{},
		CarrierFactory:         cf,
		QueueStore:             s.store,
		QueueMsgsChan:          msgs,
		WorkMsgsChan:           msgs,
		ChunkMsgsChan:          msgs,
		StopChan:               stop,
		JobLifecycleWrapper:    &fakeWrapper{},
	})
	s.Require().NoError(err)

	// Type assert to get access to SubscribeOne method
	q := qi.(*DatabaseQueue)

	// Stop the queue's internal broadcaster by signaling the stop channel
	stop <- true

	// Wait for the broadcaster to fully stop (stop channel is closed on exit)
	<-stop

	// Now call SubscribeOne after the broadcaster has stopped.
	// This should NOT block and should return nil.
	done := make(chan struct{})
	var ch <-chan listener.Notification
	go func() {
		ch = q.SubscribeOne(1, func(n listener.Notification) bool { return true })
		close(done)
	}()

	// If SubscribeOne blocks, this will timeout
	select {
	case <-done:
		// Success - SubscribeOne returned
		s.Require().Nil(ch)
	case <-time.After(time.Second):
		s.T().Fatal("SubscribeOne blocked after queue broadcaster stopped")
	}

	// Unsubscribe(nil) should not block or leak goroutines
	q.Unsubscribe(ch)
}
