package database

// Copyright (C) 2022 by RStudio, PBC

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsqueue/groups"
	"github.com/rstudio/platform-lib/v4/pkg/rsqueue/permit"
	"github.com/rstudio/platform-lib/v4/pkg/rsqueue/queue"
)

type GroupQueueSuite struct {
	suite.Suite
}

func TestGroupQueueSuite(t *testing.T) {
	suite.Run(t, &GroupQueueSuite{})
}

func (s *GroupQueueSuite) SetupSuite() {
}

func (s *GroupQueueSuite) TearDownSuite() {
}

type fakeGroup struct {
	flag        string
	endWork     []byte
	endWorkType uint8
}

func (q *fakeGroup) Type() uint64 {
	return 1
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
	return q.flag
}

func (q *fakeGroup) EndWork() groups.GroupQueueJob {
	return &fakeGroup{
		flag: groups.QueueGroupFlagEnd,
	}
}

func (q *fakeGroup) SetEndWork(endWorkType uint8, work []byte) {
	q.endWork = work
	q.endWorkType = endWorkType
}

func (q *fakeGroup) EndWorkJob() []byte {
	return q.endWork
}

func (q *fakeGroup) AbortWork() groups.GroupQueueJob {
	return &fakeGroup{
		flag: groups.QueueGroupFlagAbort,
	}
}

func (q *fakeGroup) CancelWork() groups.GroupQueueJob {
	return &fakeGroup{
		flag: groups.QueueGroupFlagCancel,
	}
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

type fakeStore struct {
	returns   queue.QueueGroupRecord
	errs      error
	begin     error
	complete  error
	exists    bool
	existsErr error
}

func (s *fakeStore) BeginTransactionQueue(ctx context.Context, description string) (queue.QueueGroupStore, error) {
	return s, s.begin
}

func (s *fakeStore) CompleteTransaction(err *error) {
	if s.complete != nil && *err == nil {
		*err = s.complete
	}
}

func (s *fakeStore) QueueGroupStart(ctx context.Context, id int64) error {
	return nil
}

func (s *fakeStore) QueueGroupComplete(ctx context.Context, id int64) (bool, bool, error) {
	return false, false, nil
}

func (s *fakeStore) QueueGroupCancel(ctx context.Context, id int64) error {
	return nil
}

func (s *fakeStore) QueueGroupClear(ctx context.Context, id int64) error {
	return nil
}

func (s *GroupQueueSuite) TestNewFactory() {
	baseQueue := &fakeQueue{}
	groupQueue := &fakeQueue{}
	gf := NewQueueGroupFactory(QueueGroupFactoryConfig{BaseQueue: baseQueue, GroupQueue: groupQueue})
	s.Equal(&DefaultQueueGroupFactory{
		baseQueue:  baseQueue,
		groupQueue: groupQueue,
	}, gf)
}

func (s *GroupQueueSuite) TestGetGroup() {
	baseQueue := &fakeQueue{}
	groupQueue := &fakeQueue{}
	gf := NewQueueGroupFactory(QueueGroupFactoryConfig{BaseQueue: baseQueue, GroupQueue: groupQueue})
	group := &fakeGroup{
		flag: groups.QueueGroupFlagStart,
	}
	gq := gf.GetGroup(group)
	s.Require().Equal(group, gq.Group())
	gq.(*DefaultGroupQueue).group = nil
	s.Equal(&DefaultGroupQueue{
		BaseQueue:  baseQueue,
		GroupQueue: groupQueue,
	}, gq)
	s.Equal("base queue", gq.BaseQueueName())
}

func (s *GroupQueueSuite) TestNewGroup() {
	baseQueue := &fakeQueue{}
	groupQueue := &fakeQueue{}
	gf := NewQueueGroupFactory(QueueGroupFactoryConfig{BaseQueue: baseQueue, GroupQueue: groupQueue})
	group := &fakeGroup{
		flag: groups.QueueGroupFlagStart,
	}
	gq, err := gf.NewGroup(group)
	s.Require().NoError(err)
	s.Equal(group, gq.Group())
	gq.(*DefaultGroupQueue).group = nil
	s.Equal(&DefaultGroupQueue{
		BaseQueue:  baseQueue,
		GroupQueue: groupQueue,
	}, gq)
}

type work struct {
	name string
}

func (work) Type() uint64 {
	return 0
}

func (s *GroupQueueSuite) TestPush() {
	ctx := context.Background()
	baseQueue := &fakeQueue{
		queue: make([]queue.Work, 0),
	}
	groupQueue := &fakeQueue{
		queue: make([]queue.Work, 0),
	}
	gf := NewQueueGroupFactory(QueueGroupFactoryConfig{BaseQueue: baseQueue, GroupQueue: groupQueue})
	group := &fakeGroup{
		flag: groups.QueueGroupFlagStart,
	}
	gq, err := gf.NewGroup(group)
	s.Require().NoError(err)

	err = gq.Push(ctx, 0, work{name: "testwork"})
	s.Require().NoError(err)
	err = gq.Push(ctx, 0, work{name: "testwork2"})
	s.Require().NoError(err)

	s.Require().Len(baseQueue.queue, 2)
	s.Require().Len(groupQueue.queue, 0)
}

func (s *GroupQueueSuite) TestPushErrs() {
	baseQueue := &fakeQueue{
		queue:  make([]queue.Work, 0),
		result: errors.New("push failed"),
	}
	groupQueue := &fakeQueue{
		queue: make([]queue.Work, 0),
	}
	group := &fakeGroup{
		flag: groups.QueueGroupFlagStart,
	}
	gf := NewQueueGroupFactory(QueueGroupFactoryConfig{BaseQueue: baseQueue, GroupQueue: groupQueue})
	gq, err := gf.NewGroup(group)
	s.Require().NoError(err)

	err = gq.Push(context.Background(), 0, work{name: "testwork"})
	s.Require().EqualError(err, "push failed")
}

func (s *GroupQueueSuite) TestStart() {
	baseQueue := &fakeQueue{
		queue: make([]queue.Work, 0),
	}
	groupQueue := &fakeQueue{
		queue: make([]queue.Work, 0),
	}
	group := &fakeGroup{
		flag: groups.QueueGroupFlagStart,
	}
	gf := NewQueueGroupFactory(QueueGroupFactoryConfig{BaseQueue: baseQueue, GroupQueue: groupQueue})
	gq, err := gf.NewGroup(group)
	s.Require().NoError(err)

	err = gq.Start(context.Background())
	s.Require().NoError(err)

	s.Require().Len(baseQueue.queue, 0)
	s.Require().Len(groupQueue.queue, 1)
}

func (s *GroupQueueSuite) TestStartErrs() {
	baseQueue := &fakeQueue{
		queue: make([]queue.Work, 0),
	}
	groupQueue := &fakeQueue{
		queue:  make([]queue.Work, 0),
		result: errors.New("start push failed"),
	}
	group := &fakeGroup{
		flag: groups.QueueGroupFlagStart,
	}
	gf := NewQueueGroupFactory(QueueGroupFactoryConfig{BaseQueue: baseQueue, GroupQueue: groupQueue})
	gq, err := gf.NewGroup(group)
	s.Require().NoError(err)

	err = gq.Start(context.Background())
	s.Require().EqualError(err, "start push failed")
}

func (s *GroupQueueSuite) TestSetEndWork() {
	baseQueue := &fakeQueue{
		queue: make([]queue.Work, 0),
	}
	groupQueue := &fakeQueue{
		queue: make([]queue.Work, 0),
	}
	group := &fakeGroup{
		flag: groups.QueueGroupFlagStart,
	}
	gf := NewQueueGroupFactory(QueueGroupFactoryConfig{BaseQueue: baseQueue, GroupQueue: groupQueue})
	gq, err := gf.NewGroup(group)
	s.Require().NoError(err)

	fe := &fakeEndWork{
		Name: "test",
	}

	err = gq.SetEndWork(context.Background(), fe, 3)
	s.Require().NoError(err)
	s.Require().Equal([]byte(`{"name":"test"}`), gq.Group().EndWorkJob())
	s.Require().Equal(uint8(3), gq.Group().EndWorkType())
}

type fakeEndWork struct {
	Name string `json:"name"`
}
