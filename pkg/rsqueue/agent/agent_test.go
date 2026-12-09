package agent

// Copyright (C) 2022 by RStudio, PBC

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/listener"
	agenttypes "github.com/rstudio/platform-lib/v4/pkg/rsqueue/agent/types"
	"github.com/rstudio/platform-lib/v4/pkg/rsqueue/metrics"
	"github.com/rstudio/platform-lib/v4/pkg/rsqueue/permit"
	"github.com/rstudio/platform-lib/v4/pkg/rsqueue/queue"
)

type AgentSuite struct {
	suite.Suite

	cEnforcer    *ConcurrencyEnforcer
	defaults     map[int64]int64
	priorities   map[int64]int64
	priorityList []int64
}

func TestAgentSuite(t *testing.T) {
	suite.Run(t, &AgentSuite{})
}

func (s *AgentSuite) SetupSuite() {
	s.priorityList = []int64{1, 3}
	s.priorities = map[int64]int64{
		1: 99,
	}
	s.defaults = map[int64]int64{
		1: 2,
		3: 2,
	}

	var err error
	s.cEnforcer, err = Concurrencies(s.defaults, s.priorities, s.priorityList)
	s.Require().NoError(err)
}

type fakeWrapper struct{}

func (f *fakeWrapper) Start(ctx context.Context, work *queue.QueueWork) (context.Context, interface{}, error) {
	return ctx, nil, nil
}

func (f *fakeWrapper) Enqueue(ctc context.Context, queueName string, work queue.Work, err error) error {
	return nil
}

func (f *fakeWrapper) Dequeue(ctx context.Context, queueName string, work queue.Work, err error) error {
	return nil
}

func (f *fakeWrapper) Finish(data interface{}) {
}

// Inherits queue.DefaultQueueSupportedTypes, which is what we really want
// to test. Adds a channel so we can reliably know when `DisableAll` is called
// to avoid test races and avoid requiring wasting test time with long timeouts.
type fakeSupportedTypes struct {
	*queue.DefaultQueueSupportedTypes
	disabled chan struct{}
}

func (f *fakeSupportedTypes) DisableAll() {
	if f.disabled != nil {
		defer close(f.disabled)
	}
	f.DefaultQueueSupportedTypes.DisableAll()
}

type FakeWork struct {
	Tag string
}

func (FakeWork) Type() uint64 {
	return 0
}

type FakeRunner struct {
	queue.BaseRunner
	err    error
	finish map[string]chan bool
	mutex  *sync.Mutex
}

func (r *FakeRunner) Run(ctx context.Context, work queue.RecursableWork) error {
	w := FakeWork{}
	err := json.Unmarshal(work.Work, &w)
	if err != nil {
		return errors.New("Invalid work")
	}
	r.mutex.Lock()
	ch := r.finish[w.Tag]
	r.mutex.Unlock()
	<-ch
	return r.err
}

type FakeQueue struct {
	deleted  int
	pollErrs chan error
	extended map[permit.Permit]int
	extend   error
	mutex    sync.Mutex
	record   error
	errs     []error
}

func (*FakeQueue) Push(ctx context.Context, priority uint64, groupId int64, work queue.Work) error {
	return nil
}
func (f *FakeQueue) WithDbTx(ctx context.Context, tx queue.QueueStore) queue.Queue {
	return f
}
func (*FakeQueue) Peek(ctx context.Context, filter func(work *queue.QueueWork) (bool, error), types ...uint64) ([]queue.QueueWork, error) {
	return nil, nil
}
func (*FakeQueue) AddressedPush(ctx context.Context, priority uint64, groupId int64, address string, work queue.Work) error {
	return nil
}
func (*FakeQueue) IsAddressInQueue(ctx context.Context, address string) (bool, error) {
	return false, nil
}
func (f *FakeQueue) PollAddress(ctx context.Context, address string) (errs <-chan error) {
	return f.pollErrs
}
func (f *FakeQueue) RecordFailure(ctx context.Context, address string, failure error) error {
	if f.record == nil {
		f.mutex.Lock()
		defer f.mutex.Unlock()
		f.errs = append(f.errs, failure)
	}
	return f.record
}
func (*FakeQueue) Get(ctx context.Context, maxPriority uint64, maxPriorityChan chan uint64, types queue.QueueSupportedTypes, stop chan bool) (*queue.QueueWork, error) {
	return nil, nil
}
func (f *FakeQueue) Extend(ctx context.Context, p permit.Permit) error {
	if f.extend == nil {
		f.mutex.Lock()
		defer f.mutex.Unlock()
		f.extended[p]++
	}
	return f.extend
}
func (f *FakeQueue) Delete(ctx context.Context, permit permit.Permit) error {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.deleted += 1
	return nil
}

// The agent calls the queue from several goroutines. Tests read the recorded
// values with these methods, which hold the mutex.

func (f *FakeQueue) recordedErrs() []error {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return append([]error(nil), f.errs...)
}

func (f *FakeQueue) deletedCount() int {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return f.deleted
}

func (f *FakeQueue) extendedCount() int {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return len(f.extended)
}
func (*FakeQueue) Name() string {
	return ""
}

func agentCfg(runner queue.WorkRunner, queue queue.Queue, cEnforcer *ConcurrencyEnforcer, supportedTypes queue.QueueSupportedTypes, msgs <-chan listener.Notification, notifyTypeWorkComplete uint8, wrapper metrics.JobLifecycleWrapper) AgentConfig {
	return AgentConfig{
		WorkRunner:             runner,
		Queue:                  queue,
		ConcurrencyEnforcer:    cEnforcer,
		SupportedTypes:         supportedTypes,
		NotificationsChan:      msgs,
		NotifyTypeWorkComplete: notifyTypeWorkComplete,
		JobLifecycleWrapper:    wrapper,
	}
}

func (s *AgentSuite) TestNewAgent() {
	supportedTypes := &queue.DefaultQueueSupportedTypes{}
	msgs := make(chan listener.Notification)
	a := NewAgent(agentCfg(&FakeRunner{}, &FakeQueue{}, s.cEnforcer, supportedTypes, msgs, 10, &fakeWrapper{}))
	var testAgent *DefaultAgent
	testAgent = a
	_ = testAgent
}

func (s *AgentSuite) TestWaitImmediate() {
	supportedTypes := &queue.DefaultQueueSupportedTypes{}
	msgs := make(chan listener.Notification)
	a := NewAgent(agentCfg(&FakeRunner{}, &FakeQueue{}, s.cEnforcer, supportedTypes, msgs, 10, &fakeWrapper{}))
	done := make(chan int64)
	result := a.Wait(context.Background(), 50, done)
	// If there are already 50 jobs running, we can only take a new job
	// if it's priority is 9 or greater
	s.Equal(uint64(1), result)
}

func (s *AgentSuite) TestWaitBlocked() {
	supportedTypes := &queue.DefaultQueueSupportedTypes{}
	msgs := make(chan listener.Notification)
	a := NewAgent(agentCfg(&FakeRunner{}, &FakeQueue{}, s.cEnforcer, supportedTypes, msgs, 10, &fakeWrapper{}))
	jobDone := make(chan int64)
	completed := false
	done := make(chan bool)

	go func() {
		result := a.Wait(context.Background(), 99, jobDone)
		s.Equal(uint64(1), result)
		completed = true
		done <- true
	}()

	// Send some messages across the queue while blocked and make sure they're discarded
	msgs <- agenttypes.NewWorkCompleteNotification("somewhere1", 10)
	msgs <- agenttypes.NewWorkCompleteNotification("somewhere2", 10)
	msgs <- agenttypes.NewWorkCompleteNotification("somewhere3", 10)

	s.False(completed)
	jobDone <- 98

	// Wait
	<-done
	s.True(completed)
}

func (s *AgentSuite) TestRunJobOk() {
	q := &FakeQueue{
		extended: make(map[permit.Permit]int),
		errs:     make([]error, 0),
	}
	finish := map[string]chan bool{
		"one":   make(chan bool),
		"two":   make(chan bool),
		"three": make(chan bool),
	}
	supportedTypes := &queue.DefaultQueueSupportedTypes{}
	msgs := make(chan listener.Notification)
	a := NewAgent(agentCfg(&FakeRunner{finish: finish, mutex: &sync.Mutex{}}, q, s.cEnforcer, supportedTypes, msgs, 10, &fakeWrapper{}))
	a.extend = time.Millisecond

	// Assume we start with three jobs
	a.runningJobs = 3
	s.Equal(int64(3), a.runningJobs)

	// Run three jobs in separate goroutines.
	// The jobs run for 10, 20, and 30 milliseconds, respectively,
	// in an attempt to force them to complete in the order we expect.
	jobDone := make(chan int64)
	maxPriorityChan := make(chan uint64)

	b1, err := json.Marshal(&FakeWork{Tag: "one"})
	s.Require().NoError(err)
	b2, err := json.Marshal(&FakeWork{Tag: "two"})
	s.Require().NoError(err)
	b3, err := json.Marshal(&FakeWork{Tag: "three"})
	s.Require().NoError(err)

	// Only two of the jobs have addresses, so we should receive two notifications
	wg := &sync.WaitGroup{}
	wg.Add(2)
	n := func(n listener.Notification) {
		wg.Done()
	}

	ctx1 := context.Background()
	ctx2 := context.Background()
	ctx3 := context.Background()

	a.running.Add(1)
	a.runningWork[permit.Permit(1234)] = ctx1
	go a.runJob(ctx1, &queue.QueueWork{WorkType: 0, Work: b1, Address: "", Permit: permit.Permit(1234)}, jobDone, maxPriorityChan, n)
	a.running.Add(1)
	a.runningWork[permit.Permit(4567)] = ctx2
	go a.runJob(ctx2, &queue.QueueWork{WorkType: 0, Work: b2, Address: "def", Permit: permit.Permit(4567)}, jobDone, maxPriorityChan, n)
	a.running.Add(1)
	a.runningWork[permit.Permit(8901)] = ctx3
	go a.runJob(ctx3, &queue.QueueWork{WorkType: 0, Work: b3, Address: "ghi", Permit: permit.Permit(8901)}, jobDone, maxPriorityChan, n)

	// Three running jobs
	s.Equal(int64(3), a.runningJobs)
	s.Len(a.runningWork, 3)

	// Since we had capacity for more running jobs, we should
	// end up sending two values across the maxPriorityChan
	maxPriorityDone := make(chan struct{})
	receivedPriority := make([]uint64, 0)
	go func() {
		defer close(maxPriorityDone)
		for i := 0; i < 3; i++ {
			p := <-maxPriorityChan
			receivedPriority = append(receivedPriority, p)
		}
	}()

	// The jobDone channel should have been sent the job counts when each
	// job completed
	go func() { time.Sleep(time.Millisecond * 3); finish["one"] <- true }()
	ct := <-jobDone
	s.Equal(int64(2), ct)
	go func() { time.Sleep(time.Millisecond * 3); finish["two"] <- true }()
	ct = <-jobDone
	s.Equal(int64(1), ct)
	go func() { time.Sleep(time.Millisecond * 3); finish["three"] <- true }()
	ct = <-jobDone
	s.Equal(int64(0), ct)

	s.Equal(int64(0), a.runningJobs)
	s.Len(a.runningWork, 0)

	// Ensure we received the max priority notifications
	<-maxPriorityDone
	s.Equal(uint64(1), receivedPriority[0])
	s.Equal(MAX_CONCURRENCY, receivedPriority[1])
	s.Equal(MAX_CONCURRENCY, receivedPriority[2])

	// Jobs b2 and b3 should have been marked as successful since they were addressed
	errs := q.recordedErrs()
	s.Require().Len(errs, 2)
	s.Nil(errs[0])
	s.Nil(errs[1])

	// Jobs should have been deleted
	s.Equal(3, q.deletedCount())

	// Queue permits should have been extended
	s.Positive(q.extendedCount())

	// Two jobs should notify that they are complete, since two have addresses
	wg.Wait()

	// The running jobs waitgroup should be done
	a.running.Wait()
}

func (s *AgentSuite) TestRunJobFails() {
	q := &FakeQueue{
		extended: make(map[permit.Permit]int),
		errs:     make([]error, 0),
	}
	finish := map[string]chan bool{
		"one": make(chan bool),
	}
	supportedTypes := &queue.DefaultQueueSupportedTypes{}
	msgs := make(chan listener.Notification)
	a := NewAgent(agentCfg(&FakeRunner{
		err:    errors.New("work failed"),
		finish: finish,
		mutex:  &sync.Mutex{},
	}, q, s.cEnforcer, supportedTypes, msgs, 10, &fakeWrapper{}))
	a.extend = 10 * time.Millisecond

	// Assume we start with three jobs
	a.runningJobs = 1

	// Run jobs in separate goroutine
	jobDone := make(chan int64)
	maxPriorityChan := make(chan uint64)

	w1 := FakeWork{Tag: "one"}

	b1, err := json.Marshal(&w1)
	s.Require().NoError(err)

	n := func(n listener.Notification) {}

	maxPriorityDone := make(chan struct{})
	go func() {
		defer close(maxPriorityDone)
		<-maxPriorityChan
	}()

	a.running.Add(1)
	go a.runJob(context.Background(), &queue.QueueWork{WorkType: 0, Work: b1, Address: "abc", Permit: permit.Permit(1234)}, jobDone, maxPriorityChan, n)

	// One running jobs
	s.Equal(int64(1), a.runningJobs)

	// The jobDone channel should have been sent the job counts when each
	// job completed
	go func() { time.Sleep(time.Millisecond * 3); finish["one"] <- true }()
	ct := <-jobDone
	s.Equal(int64(0), ct)

	// Wait on the max priority channel to be notified
	<-maxPriorityDone

	// Jobs should have been marked as failed since it was addressed
	errs := q.recordedErrs()
	s.Require().Len(errs, 1)
	s.EqualError(errs[0], "work failed")

	// Jobs should have been deleted
	s.Equal(1, q.deletedCount())

	// The running jobs waitgroup should be done
	a.running.Wait()
}

func (s *AgentSuite) TestRunJobExtendError() {
	q := &FakeQueue{
		extended: make(map[permit.Permit]int),
		extend:   errors.New("extend error"),
	}
	finish := map[string]chan bool{
		"one": make(chan bool),
	}
	supportedTypes := &queue.DefaultQueueSupportedTypes{}
	msgs := make(chan listener.Notification)
	a := NewAgent(agentCfg(&FakeRunner{finish: finish, mutex: &sync.Mutex{}}, q, s.cEnforcer, supportedTypes, msgs, 10, &fakeWrapper{}))
	a.extend = 10 * time.Millisecond
	a.runningJobs = 1

	jobDone := make(chan int64)
	maxPriorityChan := make(chan uint64)

	w1 := FakeWork{Tag: "one"}

	b1, err := json.Marshal(&w1)
	s.Require().NoError(err)

	n := func(n listener.Notification) {}

	maxPriorityDone := make(chan struct{})
	go func() {
		defer close(maxPriorityDone)
		<-maxPriorityChan
	}()

	a.running.Add(1)
	go a.runJob(context.Background(), &queue.QueueWork{WorkType: 0, Work: b1, Address: "", Permit: permit.Permit(1234)}, jobDone, maxPriorityChan, n)

	// The jobDone channel should have been sent the job counts when each
	// job completed
	go func() { time.Sleep(time.Millisecond * 3); finish["one"] <- true }()
	ct := <-jobDone
	s.Equal(int64(0), ct)

	// Wait on the max priority channel to be notified
	<-maxPriorityDone

	// Jobs should have been deleted
	s.Equal(1, q.deletedCount())

	// Extension failed, but there should be no other errors since we do a
	// best-effort to extend queue permits.
	s.Zero(q.extendedCount())

	// The running jobs waitgroup should be done
	a.running.Wait()
}

func (s *AgentSuite) TestAgentStop() {
	defer leaktest.Check(s.T())()

	q := &FakeQueue{}
	supportedTypes := &queue.DefaultQueueSupportedTypes{}
	msgs := make(chan listener.Notification)
	a := NewAgent(agentCfg(&FakeRunner{}, q, s.cEnforcer, supportedTypes, msgs, 10, &fakeWrapper{}))
	a.recursing.Add(1)
	a.running.Add(1)

	// Insert two jobs; one marked for recursion.
	ctx1 := context.Background()
	ctx2 := queue.ContextWithExpectedRecursion(ctx1)
	a.runningWork[permit.Permit(1234)] = ctx1
	a.runningWork[permit.Permit(2345)] = ctx2

	stopped := make(chan struct{})
	var err error
	go func() {
		err = a.Stop(time.Minute * 1)
		close(stopped)
	}()

	go func() {
		<-a.stop
		close(a.stop)
	}()

	a.recursing.Done()
	a.running.Done()

	// Remove the job that has been marked for recursion
	a.mutex.Lock()
	delete(a.runningWork, permit.Permit(2345))
	a.mutex.Unlock()

	// Wait for stop
	<-stopped

	s.Require().NoError(err)
}

func (s *AgentSuite) TestAgentStopTimeoutRecurse() {
	defer leaktest.Check(s.T())()

	q := &FakeQueue{}
	supportedTypes := &queue.DefaultQueueSupportedTypes{}
	supportedTypes.SetEnabled(2, true)
	supportedTypes.SetEnabled(3, true)
	msgs := make(chan listener.Notification)
	a := NewAgent(agentCfg(&FakeRunner{}, q, s.cEnforcer, supportedTypes, msgs, 10, &fakeWrapper{}))
	a.recursing.Add(1)

	// When the test ends, let the stop goroutine finish, so that it does not
	// leak. Stop returns after the timeout, but its goroutine continues.
	defer func() {
		go func() {
			<-a.stop
			close(a.stop)
		}()
		a.recursing.Done()
	}()

	stopped := make(chan struct{})
	var err error
	go func() {
		err = a.Stop(time.Millisecond * 10)
		close(stopped)
	}()

	// Wait for stop
	<-stopped

	// Should have time out, and since we were waiting on recursion, the supported
	// types list should still be populated.
	s.Require().Equal(ErrAgentStopTimeout, err)
	s.Require().ElementsMatch([]uint64{2, 3}, supportedTypes.Enabled())
}

func (s *AgentSuite) TestAgentStopTimeoutRun() {
	defer leaktest.Check(s.T())()

	q := &FakeQueue{}
	disabled := make(chan struct{})
	supportedTypes := &fakeSupportedTypes{
		DefaultQueueSupportedTypes: &queue.DefaultQueueSupportedTypes{},
		disabled:                   disabled,
	}
	supportedTypes.SetEnabled(2, true)
	supportedTypes.SetEnabled(3, true)
	msgs := make(chan listener.Notification)
	a := NewAgent(agentCfg(&FakeRunner{}, q, s.cEnforcer, supportedTypes, msgs, 10, &fakeWrapper{}))
	a.running.Add(1)

	// When the test ends, let the stop goroutine finish, so that it does not
	// leak. Stop returns after the timeout, but its goroutine continues.
	defer func() {
		go func() {
			<-a.stop
			close(a.stop)
		}()
		a.running.Done()
	}()

	stopped := make(chan struct{})
	var err error
	go func() {
		err = a.Stop(time.Millisecond * 10)
		// Wait for all types to be disabled
		<-disabled
		close(stopped)
	}()

	// Wait for stop
	<-stopped

	// Should have time out, but since we were not waiting on recursion, the supported
	// types list should be empty
	s.Require().Equal(ErrAgentStopTimeout, err)
	s.Require().Equal([]uint64{}, supportedTypes.Enabled())
}

func (s *AgentSuite) TestCheckForJobsWithRecursion() {
	a := &DefaultAgent{
		runningWork: make(map[permit.Permit]context.Context),
	}

	// Insert three jobs; two marked for recursion, one not.
	ctx1 := context.Background()
	ctx2 := queue.ContextWithExpectedRecursion(ctx1)
	ctx3 := queue.ContextWithExpectedRecursion(context.Background())
	a.runningWork[permit.Permit(1234)] = ctx1
	a.runningWork[permit.Permit(2345)] = ctx2
	a.runningWork[permit.Permit(3456)] = ctx3

	// Wait for the recursing jobs to leave the map
	done := make(chan struct{})
	var result bool
	go func() {
		defer close(done)
		result = a.waitForJobsWithRecursion(time.Second * 2)
	}()

	// Remove the two jobs that have been marked for recursion
	a.mutex.Lock()
	delete(a.runningWork, permit.Permit(2345))
	delete(a.runningWork, permit.Permit(3456))
	a.mutex.Unlock()

	<-done
	s.True(result)
}

func (s *AgentSuite) TestCheckForJobsWithRecursionTimeout() {
	a := &DefaultAgent{
		runningWork: make(map[permit.Permit]context.Context),
	}
	ctx1 := context.Background()
	ctx2 := queue.ContextWithExpectedRecursion(ctx1)
	a.runningWork[permit.Permit(1234)] = ctx1
	a.runningWork[permit.Permit(2345)] = ctx2

	done := make(chan struct{})
	var result bool
	go func() {
		defer close(done)
		result = a.waitForJobsWithRecursion(time.Millisecond)
	}()

	<-done
	s.False(result)
}

func (s *AgentSuite) TestRecurseFn() {
	defer leaktest.Check(s.T())()
	ctx := context.Background()

	a := &DefaultAgent{
		runningJobs: 2,
	}
	// recurse sends on jobDone without blocking. The buffer keeps the value
	// if the test is not yet waiting to receive it.
	jobDone := make(chan int64, 1)
	recurse := a.getRecurseFn(ctx, jobDone)
	workDone := make(chan bool)
	work := func() {
		defer close(workDone)
		<-workDone
	}

	// Start the work. recursed is closed when recurse returns.
	recursed := make(chan struct{})
	go func() {
		defer close(recursed)
		recurse(work)
	}()

	// Job done channel should be notified
	j := <-jobDone
	s.Require().Equal(int64(1), j)

	// Running job count should be reduced
	s.Require().Equal(int64(1), a.runningJobs)

	// End work, and wait for recurse to return. recurse increments the job
	// count in a deferred function, after the work ends.
	workDone <- true
	<-workDone
	<-recursed

	// Job count should be incremented to original count again
	s.Require().Equal(int64(2), a.runningJobs)

	// Start the work again
	jobDone = make(chan int64)
	recurse = a.getRecurseFn(ctx, jobDone)
	workDone = make(chan bool)
	work = func() {
		defer close(workDone)
		<-workDone
	}
	recursed = make(chan struct{})
	go func() {
		defer close(recursed)
		recurse(work)
	}()

	// Don't receive on the jobDone channel. The work should still
	// succeed since we don't block.

	// End work, and wait for recurse to return. recurse increments the job
	// count in a deferred function, after the work ends.
	workDone <- true
	<-workDone
	<-recursed

	// Job count should be incremented to original count again
	s.Require().Equal(int64(2), a.runningJobs)
}
