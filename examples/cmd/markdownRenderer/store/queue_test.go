package store

// Copyright (C) 2022 by RStudio, PBC

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io/ioutil"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/listeners/local"
	"github.com/rstudio/platform-lib/v4/pkg/rsqueue/permit"
	"github.com/rstudio/platform-lib/v4/pkg/rsqueue/queue"
)

const (
	TypeTest       uint64 = 5
	TypeTest2      uint64 = 6
	TypeGroupEvent uint64 = 7
	TypeGroupWork  uint64 = 8
)

type QueueSqliteSuite struct {
	suite.Suite

	store Store
	tmp   string
}

func TestQueueSqliteSuite(t *testing.T) {
	suite.Run(t, &QueueSqliteSuite{})
}

func (s *QueueSqliteSuite) SetupTest() {
	tmp, err := ioutil.TempFile("", "")
	s.Require().NoError(err)
	s.tmp = tmp.Name()

	llf := local.NewListenerProvider(local.ListenerProviderArgs{})
	s.store = Open(s.tmp, llf)
}

func (s *QueueSqliteSuite) TearDownTest() {
	os.Remove(s.tmp)
}

type FakeJob struct {
	Tag string `json:"tag"`
}

var nullInt64 = sql.NullInt64{}

func testPush(store Store, t *testing.T) {
	ctx := context.Background()
	err := store.QueuePush(ctx, "test", nullInt64, 8, TypeTest, &FakeJob{Tag: "8-1"}, nil)
	require.NoError(t, err)
	err = store.QueuePush(ctx, "test", nullInt64, 8, TypeTest, &FakeJob{Tag: "8-2"}, nil)
	require.NoError(t, err)
	err = store.QueuePush(ctx, "test", nullInt64, 7, TypeTest, &FakeJob{Tag: "7-1"}, nil)
	require.NoError(t, err)
	err = store.QueuePush(ctx, "test", nullInt64, 4, TypeTest, &FakeJob{Tag: "4-1"}, nil)
	require.NoError(t, err)
	err = store.QueuePush(ctx, "test", nullInt64, 0, TypeTest, &FakeJob{Tag: "0-1"}, nil)
	require.NoError(t, err)
	err = store.QueuePush(ctx, "test", nullInt64, 0, TypeTest, &FakeJob{Tag: "0-2"}, nil)
	require.NoError(t, err)
	err = store.QueuePushAddressed(ctx, "test", nullInt64, 7, TypeTest, "abc", &FakeJob{Tag: "7-2"}, nil)
	require.NoError(t, err)
	err = store.QueuePushAddressed(ctx, "test", nullInt64, 5, TypeTest, "def", &FakeJob{Tag: "5-1"}, nil)
	require.NoError(t, err)
	err = store.QueuePushAddressed(ctx, "test", nullInt64, 5, TypeTest, "def", &FakeJob{Tag: "5-1"}, nil)
	require.Equal(t, queue.ErrDuplicateAddressedPush, err)
	err = store.QueuePush(ctx, "test", nullInt64, 8, TypeTest2, &FakeJob{Tag: "8-3"}, nil)
	require.NoError(t, err)
}

func testPop(ctx context.Context, store Store, firstRun bool, delete bool, t *testing.T) (returnPermit permit.Permit, address string) {
	popOne := func(max uint64, expected interface{}, expectedType uint64) (permit.Permit, string) {
		job := FakeJob{}
		queueWork, err := store.QueuePop(ctx, "test", max, []uint64{expectedType})
		require.NoError(t, err)
		assert.NotEqual(t, permit.Permit(0), queueWork.Permit)
		assert.Equal(t, expectedType, queueWork.WorkType)
		err = json.Unmarshal(queueWork.Work, &job)
		require.NoError(t, err)
		assert.Equal(t, expected, job)
		if delete {
			err := store.QueueDelete(ctx, queueWork.Permit)
			require.NoError(t, err)
		}
		return queueWork.Permit, queueWork.Address
	}

	// Should get first, highest priority job
	// On the second run, we don't check this since the first job's
	// heartbeat should be extended and it should be invisible
	if firstRun {
		returnPermit, _ = popOne(11, FakeJob{Tag: "0-1"}, TypeTest)
	}

	// Should get next highest priority job
	popOne(2, FakeJob{Tag: "0-2"}, TypeTest)

	// Should get nothing
	queueWork, err := store.QueuePop(ctx, "test", 1, []uint64{TypeTest, TypeTest2})
	require.Error(t, err)
	assert.Nil(t, queueWork)

	// Should get next highest priority job
	popOne(8, FakeJob{Tag: "4-1"}, TypeTest)
	popOne(8, FakeJob{Tag: "5-1"}, TypeTest)
	popOne(8, FakeJob{Tag: "7-1"}, TypeTest)
	popOne(8, FakeJob{Tag: "7-2"}, TypeTest)
	popOne(8, FakeJob{Tag: "8-1"}, TypeTest)
	popOne(8, FakeJob{Tag: "8-2"}, TypeTest)
	popOne(8, FakeJob{Tag: "8-3"}, TypeTest2)

	// Should get nothing
	queueWork, err = store.QueuePop(ctx, "test", 1, []uint64{TypeTest, TypeTest2})
	require.Error(t, err)
	assert.Nil(t, queueWork)

	return
}

func (s *QueueSqliteSuite) TestQueue() {
	ctx := context.Background()
	// Push 9 items into the queue
	testPush(s.store, s.T())

	// Test popping the items.
	pt, _ := testPop(ctx, s.store, true, false, s.T())

	// Enumerate permits
	permits, err := s.store.QueuePermits(ctx, "test")
	s.Require().NoError(err)
	s.Require().Len(permits, 9)

	// Delete the permits
	for _, p := range permits {
		if p.PermitId() != pt {
			err = s.store.QueuePermitDelete(ctx, p.PermitId())
			s.Require().NoError(err)
		}
	}

	permits, err = s.store.QueuePermits(ctx, "test")
	s.Require().NoError(err)
	s.Require().Len(permits, 1)

	// Pop everything again. Everything we popped before should be
	// popped again, excepting `permit`.
	testPop(ctx, s.store, false, true, s.T())

	// Delete last job
	err = s.store.QueueDelete(ctx, pt)
	s.Require().NoError(err)

	// Nothing should remain
	queueWork, err := s.store.QueuePop(ctx, "test", 999, []uint64{TypeTest, TypeTest2})
	s.Require().Error(err)
	s.Nil(queueWork)

	// Ensure an empty slice doesn't cause an expected error
	queueWork, err = s.store.QueuePop(ctx, "test", 999, []uint64{})
	s.Require().Equal(sql.ErrNoRows, err)
}

func (s *QueueSqliteSuite) TestAddressedPush() {
	ctx := context.Background()
	err := s.store.QueuePushAddressed(ctx, "test", nullInt64, 0, TypeTest, "abc", &FakeJob{Tag: "7-2"}, nil)
	s.Require().NoError(err)
	err = s.store.QueuePushAddressed(ctx, "test", nullInt64, 0, TypeTest, "def", &FakeJob{Tag: "5-1"}, nil)
	s.Require().NoError(err)

	// Duplicate errs
	err = s.store.QueuePushAddressed(ctx, "test", nullInt64, 0, TypeTest, "def", &FakeJob{Tag: "5-1"}, nil)
	s.Require().Equal(queue.ErrDuplicateAddressedPush, err)

	// Addresses should not be completed
	done, err := s.store.IsQueueAddressComplete(ctx, "abc")
	s.Require().NoError(err)
	s.False(done)
	done, err = s.store.IsQueueAddressComplete(ctx, "def")
	s.Require().NoError(err)
	s.False(done)

	// Attempt to pop a type that doesn't exist in the queue
	queueWork, err := s.store.QueuePop(ctx, "test", 0, []uint64{888})
	s.Require().Equal(sql.ErrNoRows, err)

	// Pop one item
	job := FakeJob{}
	queueWork, err = s.store.QueuePop(ctx, "test", 0, []uint64{TypeTest, TypeTest2})
	s.Require().NoError(err)
	s.Equal(TypeTest, queueWork.WorkType)
	s.Equal("abc", queueWork.Address)
	err = json.Unmarshal(queueWork.Work, &job)
	s.Require().NoError(err)
	s.Equal(FakeJob{Tag: "7-2"}, job)
	err = s.store.QueueDelete(ctx, queueWork.Permit)
	s.Require().NoError(err)

	// First address should be completed
	done, err = s.store.IsQueueAddressComplete(ctx, "abc")
	s.Require().NoError(err)
	s.True(done)
	done, err = s.store.IsQueueAddressComplete(ctx, "def")
	s.Require().NoError(err)
	s.False(done)

	// Pop second item
	queueWork, err = s.store.QueuePop(ctx, "test", 0, []uint64{TypeTest, TypeTest2})
	s.Require().NoError(err)
	s.Equal(TypeTest, queueWork.WorkType)
	s.Equal("def", queueWork.Address)
	err = json.Unmarshal(queueWork.Work, &job)
	s.Require().NoError(err)
	s.Equal(FakeJob{Tag: "5-1"}, job)
	err = s.store.QueueDelete(ctx, queueWork.Permit)
	s.Require().NoError(err)

	// Second address should be completed
	done, err = s.store.IsQueueAddressComplete(ctx, "def")
	s.Require().NoError(err)
	s.True(done)

	// Record error for second address
	err = s.store.QueueAddressedComplete(ctx, "def", errors.New("some error"))
	s.Require().NoError(err)

	// Second address should be completed, but with error
	done, err = s.store.IsQueueAddressComplete(ctx, "def")
	s.Require().EqualError(err, "some error")
	s.True(done)

	// Cannot check for empty address
	_, err = s.store.IsQueueAddressComplete(ctx, "   ")
	s.EqualError(err, "no address provided for IsQueueAddressComplete")
}

func (s *QueueSqliteSuite) TestQueueGroups() {
	ctx := context.Background()
	// Push some items without a group
	err := s.store.QueuePush(ctx, "test", nullInt64, 1, TypeTest, &FakeJob{Tag: "0-1"}, nil)
	s.Require().NoError(err)
	err = s.store.QueuePush(ctx, "test", nullInt64, 1, TypeTest, &FakeJob{Tag: "0-2"}, nil)
	s.Require().NoError(err)

	// Now, create a queue group
	group, err := s.store.QueueNewGroup("Sync-test")
	s.Require().NoError(err)
	s.Require().IsType(&QueueGroup{}, group)
	g := group.(*QueueGroup)
	s.Equal("Sync-test", g.Name)
	s.False(g.Cancelled)

	// Creating the same named group should fail; names are unique, but we should get the progressGuid of the existing item back.
	_, err = s.store.QueueNewGroup("Sync-test")
	s.Require().Error(err)
	s.Require().Regexp("^UNIQUE constraint failed.+$", err.Error())

	// Mark the queue group as started
	err = s.store.QueueGroupStart(ctx, g.GroupId())
	s.Require().NoError(err)

	// Push some items with our new group. Give them a zero
	// priority so we can guarantee they'll be popped first
	var groupInt64 = sql.NullInt64{Int64: int64(g.ID), Valid: true}
	err = s.store.QueuePush(ctx, "test", groupInt64, 0, TypeTest, &FakeJob{Tag: "0-3"}, nil)
	s.Require().NoError(err)
	err = s.store.QueuePush(ctx, "test", groupInt64, 0, TypeTest2, &FakeJob{Tag: "0-4"}, nil)
	s.Require().NoError(err)

	// Queue group should not be done. It just started
	done, _, err := s.store.QueueGroupComplete(ctx, int64(g.ID))
	s.Require().NoError(err)
	s.False(done)

	// Peek for the scheduled work
	peek, err := s.store.QueuePeek(ctx, TypeTest)
	s.Require().NoError(err)
	s.Require().Equal([]queue.QueueWork{
		{
			Address:  "",
			WorkType: TypeTest,
			Work:     []byte("{\"tag\":\"0-1\"}"),
		},
		{
			Address:  "",
			WorkType: TypeTest,
			Work:     []byte("{\"tag\":\"0-2\"}"),
		},
		{
			Address:  "",
			WorkType: TypeTest,
			Work:     []byte("{\"tag\":\"0-3\"}"),
		},
	}, peek)

	// Pop one item
	job := FakeJob{}
	queueWork, err := s.store.QueuePop(ctx, "test", 0, []uint64{TypeTest, TypeTest2})
	s.Require().NoError(err)
	s.Equal(TypeTest, queueWork.WorkType)
	err = json.Unmarshal(queueWork.Work, &job)
	s.Require().NoError(err)
	s.Equal(FakeJob{Tag: "0-3"}, job)
	err = s.store.QueueDelete(ctx, queueWork.Permit)
	s.Require().NoError(err)

	// Queue group should still not be done.
	done, _, err = s.store.QueueGroupComplete(ctx, int64(g.ID))
	s.Require().NoError(err)
	s.False(done)

	// Pop another item
	queueWork, err = s.store.QueuePop(ctx, "test", 0, []uint64{TypeTest, TypeTest2})
	s.Require().NoError(err)
	s.Equal(TypeTest2, queueWork.WorkType)
	err = json.Unmarshal(queueWork.Work, &job)
	s.Require().NoError(err)
	s.Equal(FakeJob{Tag: "0-4"}, job)
	err = s.store.QueueDelete(ctx, queueWork.Permit)
	s.Require().NoError(err)

	// Queue group should now be done
	done, cancelled, err := s.store.QueueGroupComplete(ctx, int64(g.ID))
	s.Require().NoError(err)
	s.True(done)
	s.False(cancelled)

	// To avoid import cycle, create a type to simulate the queue
	// work we place in the queue.
	type qgWork struct {
		Name        string `json:"name"`
		GroupId     int64  `json:"group_id"`
		MacroGuid   string `json:"macro_guid"`
		SourceId    uint64 `json:"source_id"`
		Flag        string `json:"flag"`
		EndWorkType uint8  `json:"end_work_type"`
		EndWork     []byte `json:"end_work"`
		StatsID     uint64 `json:"stats_id"`
	}
	groupWork := qgWork{
		Name:        "test-group",
		GroupId:     int64(g.ID), // Group ID must match group
		MacroGuid:   "abc123",
		SourceId:    3,
		Flag:        "START",
		EndWorkType: 25,
		StatsID:     23,
	}

	// Push a queue group job into the queue. This will prevent QueueGroupExists from returning
	// false since it also evaluates work for the group.
	err = s.store.QueuePush(ctx, "test", sql.NullInt64{}, 0, TypeGroupEvent, &groupWork, nil)
	s.Require().NoError(err)

	// Peek for the group event
	peek, err = s.store.QueuePeek(ctx, TypeGroupEvent)
	s.Require().NoError(err)
	s.Require().Equal([]queue.QueueWork{
		{
			Address:  "",
			WorkType: TypeGroupEvent,
			Work:     []byte(`{"name":"test-group","group_id":1,"macro_guid":"abc123","source_id":3,"flag":"START","end_work_type":25,"end_work":null,"stats_id":23}`),
		},
	}, peek)

	// Remove the work for the queue group
	queueWork, err = s.store.QueuePop(ctx, "test", 0, []uint64{TypeGroupEvent})
	s.Require().NoError(err)
	s.Equal(TypeGroupEvent, queueWork.WorkType)
	err = s.store.QueueDelete(ctx, queueWork.Permit)
	s.Require().NoError(err)

	// Peek for the group event
	peek, err = s.store.QueuePeek(ctx, TypeGroupEvent)
	s.Require().NoError(err)
	s.Require().Equal([]queue.QueueWork{}, peek)

	// Push a sync prep work item
	type mockPrepWork struct {
		StatId   uint64 `json:"stat_id"`
		Guid     string `json:"guid"`
		SourceId uint64 `json:"source_id"`
	}
	prep := &mockPrepWork{
		Guid:     "abc",
		StatId:   123,
		SourceId: 3,
	}
	err = s.store.QueuePush(ctx, "test", sql.NullInt64{}, 0, TypeGroupWork, &prep, nil)
	s.Require().NoError(err)

	// Remove the work for the queue group
	queueWork, err = s.store.QueuePop(ctx, "test", 0, []uint64{TypeGroupWork})
	s.Require().NoError(err)
	s.Equal(TypeGroupWork, queueWork.WorkType)
	err = s.store.QueueDelete(ctx, queueWork.Permit)
	s.Require().NoError(err)
}

func (s *QueueSqliteSuite) TestQueueGroupStart() {
	// Create a queue group
	group, err := s.store.QueueNewGroup("test-group")
	s.Require().NoError(err)
	s.Require().IsType(&QueueGroup{}, group)
	g := group.(*QueueGroup)
	s.Equal("test-group", g.Name)
	s.False(g.Started)

	// Start
	err = s.store.QueueGroupStart(context.Background(), int64(g.ID))
	s.Require().NoError(err)

	// Get group
	var started bool
	err = s.store.(*store).db.Raw(`SELECT started FROM queue_group WHERE id = ?`, g.ID).Scan(&started).Error
	s.Require().NoError(err)
	s.True(started)
}

func (s *QueueSqliteSuite) TestQueueUpdateGroup() {
	// Create a queue group
	group, err := s.store.QueueNewGroup("test-group")
	s.Require().NoError(err)
	s.Require().IsType(&QueueGroup{}, group)
	g := group.(*QueueGroup)
	g.Started = true
	g.Cancelled = true

	_, err = QueueUpdateGroup(s.store.(*store).db, g)
	s.Require().NoError(err)

	// Get group
	var started bool
	err = s.store.(*store).db.Raw(`SELECT started FROM queue_group WHERE id = ?`, g.ID).Scan(&started).Error
	s.Require().NoError(err)
	s.True(started)

	var cancelled bool
	err = s.store.(*store).db.Raw(`SELECT cancelled FROM queue_group WHERE id = ?`, g.ID).Scan(&cancelled).Error
	s.Require().NoError(err)
	s.True(cancelled)
}

func (s *QueueSqliteSuite) TestQueueGroupPopStarted() {
	ctx := context.Background()

	// Create a queue group
	group, err := s.store.QueueNewGroup("test-group")
	s.Require().NoError(err)
	s.Require().IsType(&QueueGroup{}, group)
	g := group.(*QueueGroup)
	s.Equal("test-group", g.Name)

	// Push some items with our new group.
	var groupInt64 = sql.NullInt64{Int64: int64(g.ID), Valid: true}
	err = s.store.QueuePush(ctx, "test", groupInt64, 0, TypeTest, &FakeJob{Tag: "0-3"}, nil)
	s.Require().NoError(err)
	err = s.store.QueuePush(ctx, "test", groupInt64, 0, TypeTest2, &FakeJob{Tag: "0-4"}, nil)
	s.Require().NoError(err)

	// Push one item without a group
	err = s.store.QueuePush(ctx, "test", nullInt64, 1, TypeTest, &FakeJob{Tag: "0-1"}, nil)
	s.Require().NoError(err)

	// Pop one item. Should get the item without a queue group, even
	// though it has a lower priority
	job := FakeJob{}
	queueWork, err := s.store.QueuePop(ctx, "test", 100, []uint64{TypeTest, TypeTest2})
	s.Require().NoError(err)
	s.Equal(TypeTest, queueWork.WorkType)
	err = json.Unmarshal(queueWork.Work, &job)
	s.Require().NoError(err)
	s.Require().Equal(permit.Permit(1), queueWork.Permit)
	s.Equal(FakeJob{Tag: "0-1"}, job)
	err = s.store.QueueDelete(ctx, queueWork.Permit)
	s.Require().NoError(err)

	// Attempt to pop another item. Nothing should be returned since the group
	// hasn't been started
	_, err = s.store.QueuePop(ctx, "test", 100, []uint64{TypeTest, TypeTest2})
	s.Require().Equal(sql.ErrNoRows, err)

	// Mark the queue group as started
	err = s.store.QueueGroupStart(ctx, int64(g.ID))
	s.Require().NoError(err)

	// Pop one item
	job = FakeJob{}
	queueWork, err = s.store.QueuePop(ctx, "test", 100, []uint64{TypeTest, TypeTest2})
	s.Require().NoError(err)
	s.Equal(TypeTest, queueWork.WorkType)
	err = json.Unmarshal(queueWork.Work, &job)
	s.Require().NoError(err)
	s.Equal(FakeJob{Tag: "0-3"}, job)
	err = s.store.QueueDelete(ctx, queueWork.Permit)
	s.Require().NoError(err)

	// Pop another item
	queueWork, err = s.store.QueuePop(ctx, "test", 100, []uint64{TypeTest, TypeTest2})
	s.Require().NoError(err)
	s.Equal(TypeTest2, queueWork.WorkType)
	err = json.Unmarshal(queueWork.Work, &job)
	s.Require().NoError(err)
	s.Equal(FakeJob{Tag: "0-4"}, job)
	err = s.store.QueueDelete(ctx, queueWork.Permit)
	s.Require().NoError(err)

	// Queue group should now be done
	done, cancelled, err := s.store.QueueGroupComplete(ctx, int64(g.ID))
	s.Require().NoError(err)
	s.True(done)
	s.False(cancelled)
}

func (s *QueueSqliteSuite) TestQueueGroupClear() {
	ctx := context.Background()

	// Create a queue group
	group, err := s.store.QueueNewGroup("test-group")
	s.Require().NoError(err)
	s.Require().IsType(&QueueGroup{}, group)
	g := group.(*QueueGroup)
	s.Equal("test-group", g.Name)

	// Push some items with our new group.
	var groupInt64 = sql.NullInt64{Int64: int64(g.ID), Valid: true}
	err = s.store.QueuePush(ctx, "test", groupInt64, 0, TypeTest, &FakeJob{Tag: "0-3"}, nil)
	s.Require().NoError(err)
	err = s.store.QueuePush(ctx, "test", groupInt64, 0, TypeTest, &FakeJob{Tag: "0-4"}, nil)
	s.Require().NoError(err)

	// Mark the queue group as started
	err = s.store.QueueGroupStart(ctx, int64(g.ID))
	s.Require().NoError(err)

	// Queue group should not be done. It just started
	done, _, err := s.store.QueueGroupComplete(ctx, int64(g.ID))
	s.Require().NoError(err)
	s.False(done)

	// Clear the group queue
	err = s.store.QueueGroupClear(ctx, int64(g.ID))
	s.Require().NoError(err)

	// Queue group should now be done
	done, cancelled, err := s.store.QueueGroupComplete(ctx, int64(g.ID))
	s.Require().NoError(err)
	s.True(done)
	s.False(cancelled)
}

func (s *QueueSqliteSuite) TestQueueGroupCancel() {
	ctx := context.Background()

	// Create a queue group
	group, err := s.store.QueueNewGroup("test-group")
	s.Require().NoError(err)
	s.Require().IsType(&QueueGroup{}, group)
	g := group.(*QueueGroup)
	s.Equal("test-group", g.Name)

	// Push some items with our new group. Give them a zero
	// priority so we can guarantee they'll be popped first
	var groupInt64 = sql.NullInt64{Int64: int64(g.ID), Valid: true}
	err = s.store.QueuePush(ctx, "test", groupInt64, 0, TypeTest, &FakeJob{Tag: "0-3"}, nil)
	s.Require().NoError(err)
	err = s.store.QueuePush(ctx, "test", groupInt64, 0, TypeTest, &FakeJob{Tag: "0-4"}, nil)
	s.Require().NoError(err)

	// Mark the queue group as started
	err = s.store.QueueGroupStart(ctx, int64(g.ID))
	s.Require().NoError(err)

	// Queue group should not be done. It just started
	done, _, err := s.store.QueueGroupComplete(ctx, int64(g.ID))
	s.Require().NoError(err)
	s.False(done)

	// Cancel the queue group
	err = s.store.QueueGroupCancel(ctx, int64(g.ID))
	s.Require().NoError(err)

	// Clear the group queue
	err = s.store.QueueGroupClear(ctx, int64(g.ID))
	s.Require().NoError(err)

	// Queue group should now be done
	done, cancelled, err := s.store.QueueGroupComplete(ctx, int64(g.ID))
	s.Require().NoError(err)
	s.True(done)
	s.True(cancelled)
}

func (s *QueueSqliteSuite) TestAddressFailure() {
	ctx := context.Background()
	// Fail
	address := "abcdefg"
	// Pass a generic error
	err := s.store.QueueAddressedComplete(ctx, address, errors.New("first error"))
	s.Require().NoError(err)
	err = s.store.(*store).QueueAddressedCheck(address)
	s.EqualError(err, "first error")

	// Should be castable to queue.QueueError pointer
	queueError, ok := err.(*queue.QueueError)
	s.Require().True(ok)
	s.Equal(&queue.QueueError{
		Code:    0, // Not set on generic error
		Message: "first error",
	}, queueError)

	// Fail again, but pass a typed error
	err = s.store.QueueAddressedComplete(ctx, address, &queue.QueueError{Code: 404, Message: "second error"})
	s.Require().NoError(err)
	err = s.store.(*store).QueueAddressedCheck(address)
	s.EqualError(err, "second error")

	// Should be castable to queue.QueueError pointer
	queueError, ok = err.(*queue.QueueError)
	s.Require().True(ok)
	s.Equal(&queue.QueueError{
		Code:    404,
		Message: "second error",
	}, queueError)

	// Don't fail
	err = s.store.QueueAddressedComplete(ctx, address, nil)
	s.Require().NoError(err)
	s.Nil(s.store.(*store).QueueAddressedCheck(address))
}

func (s *QueueSqliteSuite) TestIsQueueAddressInProgress() {
	ctx := context.Background()

	// Is a non-existing address in the queue?
	found, err := s.store.IsQueueAddressInProgress(ctx, "def")
	s.Require().NoError(err)
	s.Require().False(found)

	// Add the address to the queue
	err = s.store.QueuePushAddressed(ctx, "test", nullInt64, 0, TypeTest, "def", &FakeJob{Tag: "5-1"}, nil)
	s.Require().NoError(err)

	// Now it should be found
	found, err = s.store.IsQueueAddressInProgress(ctx, "def")
	s.Require().NoError(err)
	s.Require().True(found)

	// Complete the work
	err = s.store.QueueAddressedComplete(ctx, "def", nil)
	s.Require().NoError(err)
	found, err = s.store.IsQueueAddressInProgress(ctx, "def")

	// Now it should not be found
	s.Require().NoError(err)
	s.Require().True(found)
}
