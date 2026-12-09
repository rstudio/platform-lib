package groups

// Copyright (C) 2022 by RStudio, PBC

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsqueue/permit"
	"github.com/rstudio/platform-lib/v4/pkg/rsqueue/queue"
)

type QueueGroupRunnerSuite struct {
	suite.Suite
}

func TestQueueGroupRunnerSuite(t *testing.T) {
	suite.Run(t, &QueueGroupRunnerSuite{})
}

func (s *QueueGroupRunnerSuite) SetupSuite() {
}

func (s *QueueGroupRunnerSuite) TearDownSuite() {
}

type fakeRunnerProvider struct {
	// Used by IsReady
	ready    chan bool
	readyErr error

	// Used by IsComplete
	complete       chan bool
	completeResult bool
	completeErr    error

	// Used by method matching name
	beginErr  error
	cancelErr error
	abortErr  error
	clearErr  error

	// Used by Fail
	failRecordErr error
	failErr       error
}

func (s *fakeRunnerProvider) IsReady(job GroupQueueJob) error {
	if s.ready != nil {
		defer close(s.ready)
		<-s.ready
	}
	return s.readyErr
}

func (s *fakeRunnerProvider) IsComplete(job GroupQueueJob) (cancelled bool, err error) {
	if s.complete != nil {
		defer close(s.complete)
		<-s.complete
	}
	return s.completeResult, s.completeErr
}

func (s *fakeRunnerProvider) Begin(job GroupQueueJob) error {
	return s.beginErr
}

func (s *fakeRunnerProvider) Cancel(job GroupQueueJob) error {
	return s.cancelErr
}

func (s *fakeRunnerProvider) Abort(job GroupQueueJob) error {
	return s.abortErr
}

func (s *fakeRunnerProvider) Clear(job GroupQueueJob) error {
	return s.clearErr
}

func (s *fakeRunnerProvider) Fail(job GroupQueueJob, err error) error {
	s.failRecordErr = err
	return s.failErr
}

type fakeFactory struct {
	get    GroupQueueEndRunner
	getErr error
}

func (f *fakeFactory) AddRunner(t uint8, runner GroupQueueEndRunner) {
}

func (f *fakeFactory) GetRunner(t uint8) (GroupQueueEndRunner, error) {
	return f.get, f.getErr
}

type fakeQueue struct {
	result    error
	queue     []queue.Work
	extended  int
	extendErr error
	pollErrs  chan error
	record    error
}

func (f *fakeQueue) Push(ctx context.Context, priority uint64, groupId int64, work queue.Work) error {
	f.queue = append(f.queue, work)
	return f.result
}
func (f *fakeQueue) WithDbTx(ctx context.Context, tx queue.QueueStore) queue.Queue {
	return f
}
func (f *fakeQueue) Peek(ctx context.Context, filter func(work *queue.QueueWork) (bool, error), types ...uint64) ([]queue.QueueWork, error) {
	return nil, nil
}
func (f *fakeQueue) AddressedPush(ctx context.Context, priority uint64, groupId int64, address string, work queue.Work) error {
	return nil
}
func (f *fakeQueue) IsAddressInQueue(ctx context.Context, address string) (bool, error) {
	return false, nil
}
func (f *fakeQueue) PollAddress(ctx context.Context, address string) (errs <-chan error) {
	return f.pollErrs
}
func (f *fakeQueue) RecordFailure(ctx context.Context, address string, failure error) error {
	return f.record
}
func (f *fakeQueue) Get(ctx context.Context, maxPriority uint64, maxPriorityChan chan uint64, types queue.QueueSupportedTypes, stop chan bool) (*queue.QueueWork, error) {
	return nil, errors.New("n/i")
}

func (f *fakeQueue) Extend(ctx context.Context, permit permit.Permit) error {
	f.extended += 1
	return f.extendErr
}

func (f *fakeQueue) Delete(ctx context.Context, permit permit.Permit) error {
	return errors.New("n/i")
}

func (f *fakeQueue) Name() string {
	return "base queue"
}

type fakeGroup struct {
	TypeVal     uint64 `json:"type"`
	Value       string `json:"value"`
	FlagVal     string `json:"flag"`
	endWork     []byte
	endWorkType uint8
}

func (q *fakeGroup) Type() uint64 {
	return q.TypeVal
}

func (q *fakeGroup) EndWorkType() uint8 {
	return q.endWorkType
}

func (q *fakeGroup) GroupId() int64 {
	return 22
}

func (q *fakeGroup) Name() string {
	return "fakeName"
}

func (q *fakeGroup) Flag() string {
	return q.FlagVal
}

func (q *fakeGroup) EndWork() GroupQueueJob {
	return &fakeGroup{
		FlagVal: QueueGroupFlagEnd,
	}
}

func (q *fakeGroup) SetEndWork(endWorkType uint8, work []byte) {
	q.endWork = work
	q.endWorkType = endWorkType
}

func (q *fakeGroup) EndWorkJob() []byte {
	return q.endWork
}

func (q *fakeGroup) AbortWork() GroupQueueJob {
	return &fakeGroup{
		FlagVal: QueueGroupFlagAbort,
	}
}

func (q *fakeGroup) CancelWork() GroupQueueJob {
	return &fakeGroup{
		FlagVal: QueueGroupFlagCancel,
	}
}

func runnerCfg(q queue.Queue, provider GroupQueueProvider, matcher TypeMatcher, endRunnerFactory GroupQueueEndRunnerFactory, recurser *queue.OptionalRecurser) QueueGroupRunnerConfig {
	return QueueGroupRunnerConfig{
		Queue:            q,
		Provider:         provider,
		TypeMatcher:      matcher,
		EndRunnerFactory: endRunnerFactory,
		Recurser:         recurser,
	}
}

func (s *QueueGroupRunnerSuite) TestNewRunner() {
	q := &fakeQueue{}
	provider := &fakeRunnerProvider{}
	factory := &fakeFactory{}
	matcher := NewMatcher("type")
	rec := queue.NewOptionalRecurser(queue.OptionalRecurserConfig{FatalRecurseCheck: false})
	r := NewQueueGroupRunner(runnerCfg(q, provider, matcher, factory, rec))
	s.Equal(&QueueGroupRunner{
		queue:            q,
		provider:         provider,
		matcher:          matcher,
		endRunnerFactory: factory,
		recurser:         rec,
		wg:               &sync.WaitGroup{},
	}, r)
}

func (s *QueueGroupRunnerSuite) TestUnmarshal() {
	q := &fakeQueue{}
	provider := &fakeRunnerProvider{}
	factory := &fakeFactory{}
	matcher := NewMatcher("type")
	matcher.Register(3, &fakeGroup{})
	rec := queue.NewOptionalRecurser(queue.OptionalRecurserConfig{FatalRecurseCheck: false})
	r := NewQueueGroupRunner(runnerCfg(q, provider, matcher, factory, rec))

	// Ok case
	work := []byte(`{"type":3,"value":"a test"}`)
	gqj, err := r.unmarshal(work)
	s.Require().NoError(err)
	s.Require().Equal(&fakeGroup{
		TypeVal: 3,
		Value:   "a test",
	}, gqj)

	// Raw unmarshal error
	work = []byte(`{!`)
	_, err = r.unmarshal(work)
	s.Require().Error(err)
	s.Require().Regexp("^error unmarshalling raw message.+$", err.Error())

	// No data type field
	work = []byte(`{"type-missing":3,"value":"a test"}`)
	_, err = r.unmarshal(work)
	s.Require().EqualError(err, "message does not contain data type field type")

	// Error unmarshalling message data type
	work = []byte(`{"type":{"name":"myName"},"value":"a test"}`)
	_, err = r.unmarshal(work)
	s.Require().Error(err)
	s.Require().Regexp("^error unmarshalling message data type.+$", err.Error())

	// No matcher for type
	work = []byte(`{"type":222,"value":"a test"}`)
	_, err = r.unmarshal(work)
	s.Require().EqualError(err, "no matcher type found for 222: MissingType error")

	// Job unmarshal error
	work = []byte(`{"type":3,"value":{"json":"object"}}`)
	_, err = r.unmarshal(work)
	s.Require().Error(err)
	s.Require().Regexp("^error unmarshalling JSON:.+$", err.Error())
}

func (s *QueueGroupRunnerSuite) TestRun() {
	q := &fakeQueue{}
	p := &fakeRunnerProvider{}
	factory := &fakeFactory{}
	matcher := NewMatcher("type")
	matcher.Register(3, &fakeGroup{})
	r := NewQueueGroupRunner(runnerCfg(q, p, matcher, factory, &queue.OptionalRecurser{}))
	ctx := context.Background()

	// Unmarshal errs
	work := queue.RecursableWork{
		Work: []byte(`{!`),
	}
	err := r.Run(ctx, work)
	s.Require().Error(err)
	s.Require().Regexp("^error unmarshalling .*$", err.Error())

	// Run failure results in cancel, clear, fail
	p.completeErr = errors.New("complete error")
	work.Work = []byte(`{"type":3,"value":"something","flag":"START"}`)
	err = r.Run(ctx, work)
	s.Require().EqualError(err, "complete error")

	// Run failure with cancel error
	p.cancelErr = errors.New("cancel error")
	err = r.Run(ctx, work)
	s.Require().EqualError(err, "cancel error")

	// Run failure with clear error
	p.cancelErr = nil
	p.clearErr = errors.New("clear error")
	err = r.Run(ctx, work)
	s.Require().EqualError(err, "clear error")

	// Run failure with fail error
	p.clearErr = nil
	p.failErr = errors.New("fail error")
	err = r.Run(ctx, work)
	s.Require().EqualError(err, "fail error")
	s.Require().EqualError(p.failRecordErr, "complete error")

	// Success
	p.completeErr = nil
	err = r.Run(ctx, work)
	s.Require().NoError(err)
}

func (s *QueueGroupRunnerSuite) TestRunInternal() {
	q := &fakeQueue{}
	p := &fakeRunnerProvider{}
	factory := &fakeFactory{}
	matcher := NewMatcher("type")
	r := NewQueueGroupRunner(runnerCfg(q, p, matcher, factory, &queue.OptionalRecurser{}))
	ctx := context.Background()

	// Error on provider ready check
	job := &fakeGroup{FlagVal: QueueGroupFlagStart}
	p.readyErr = errors.New("ready error")
	err := r.run(ctx, job)
	s.Require().EqualError(err, "ready error")

	// Error on provider begin
	p.readyErr = nil
	p.beginErr = errors.New("begin error")
	err = r.run(ctx, job)
	s.Require().EqualError(err, "begin error")

	// Error on provider completion check
	p.beginErr = nil
	p.completeErr = errors.New("complete error")
	err = r.run(ctx, job)
	s.Require().EqualError(err, "complete error")

	// Error on push
	p.completeErr = nil
	q.result = errors.New("push error")
	err = r.run(ctx, job)
	s.Require().EqualError(err, "push error")

	// Error on cancelled push
	p.completeResult = true
	err = r.run(ctx, job)
	s.Require().EqualError(err, "push error")

	// Error on provider cancel
	q.result = nil
	job.FlagVal = QueueGroupFlagCancel
	p.cancelErr = errors.New("cancel error")
	err = r.run(ctx, job)
	s.Require().EqualError(err, "cancel error")

	// Error on provider clear after cancel
	p.cancelErr = nil
	p.clearErr = errors.New("clear error")
	err = r.run(ctx, job)
	s.Require().EqualError(err, "clear error")

	// Error on retrieving end runner
	p.clearErr = nil
	job.FlagVal = QueueGroupFlagEnd
	factory.getErr = errors.New("get runner error")
	err = r.run(ctx, job)
	s.Require().EqualError(err, "get runner error")

	// Error on running end work
	factory.getErr = nil
	factory.get = &fakeRunner{err: errors.New("runner run error")}
	err = r.run(ctx, job)
	s.Require().EqualError(err, "runner run error")

	// Error on provider abort
	factory.get = &fakeRunner{}
	p.abortErr = errors.New("abort error")
	job.FlagVal = QueueGroupFlagAbort
	err = r.run(ctx, job)
	s.Require().EqualError(err, "abort error")

	// Success
	job.FlagVal = QueueGroupFlagStart
	p.abortErr = nil
	err = r.run(ctx, job)
	s.Require().NoError(err)
	job.FlagVal = QueueGroupFlagCancel
	err = r.run(ctx, job)
	s.Require().NoError(err)
	job.FlagVal = QueueGroupFlagAbort
	err = r.run(ctx, job)
	s.Require().NoError(err)
	job.FlagVal = QueueGroupFlagEnd
	err = r.run(ctx, job)
	s.Require().NoError(err)
}

func (s *QueueGroupRunnerSuite) TestStop() {
	r := &QueueGroupRunner{
		wg: &sync.WaitGroup{},
	}

	// Nothing waiting
	err := r.Stop(time.Millisecond * 100)
	s.Require().NoError(err)

	// Timeout
	r.wg.Add(1)
	err = r.Stop(time.Millisecond * 1)
	s.Require().Equal(ErrQueueGroupStopTimeout, err)

	// Wait
	go func() {
		defer r.wg.Done()
		time.Sleep(time.Millisecond * 10)
	}()
	err = r.Stop(time.Millisecond * 500)
	s.Require().NoError(err)
}
