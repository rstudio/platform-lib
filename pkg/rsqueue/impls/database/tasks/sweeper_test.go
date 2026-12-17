package tasks

// Copyright (C) 2022 by RStudio, PBC

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsqueue/queue"
)

type SweeperSuite struct {
	suite.Suite

	store *QueueTestStore
}

func TestSweeperSuite(t *testing.T) {
	suite.Run(t, &SweeperSuite{})
}

func (s *SweeperSuite) SetupSuite() {
	s.store = &QueueTestStore{}
}

func (s *SweeperSuite) SetupTest() {
	s.store.err = nil
	s.store.hasAddress = true
}

func (s *SweeperSuite) TestSweepOk() {
	cstore := &QueueTestStore{
		permits: []queue.QueuePermit{
			&fakePermit{
				permitId: 23,
			},
			&fakePermit{
				permitId: 24,
			},
			&fakePermit{
				permitId: 25,
			},
		},
	}
	monitor := &fakeMonitor{
		resultMap: map[uint64]bool{
			23: true,
		},
	}
	q := &DatabaseQueueSweeperTask{
		store:   cstore,
		monitor: monitor,
	}

	q.Run(context.Background())
	s.Require().Equal(1, cstore.permitsCalled)
	s.Require().Equal(2, cstore.permitsDeleted)
}

func (s *SweeperSuite) TestSweepErrs() {
	cstore := &QueueTestStore{
		permitsErr: errors.New("cannot list permits"),
	}
	q := &DatabaseQueueSweeperTask{
		store: cstore,
	}

	q.Run(context.Background())
	s.Require().Equal(1, cstore.permitsCalled)
}

// TestSweepOkCommits establishes the baseline for the test below: a sweep that
// deletes every expired permit without error completes with a nil error, which is
// what a real store commits on.
func (s *SweeperSuite) TestSweepOkCommits() {
	cstore := &QueueTestStore{
		permits: []queue.QueuePermit{
			&fakePermit{permitId: 23},
			&fakePermit{permitId: 24},
		},
	}
	q := &DatabaseQueueSweeperTask{
		store:   cstore,
		monitor: &fakeMonitor{},
	}

	q.Run(context.Background())
	s.Require().Equal(2, cstore.permitsDeleted)
	s.Require().Equal(1, cstore.completeCalled)
	s.Require().Nil(cstore.completedWith)
}

// TestSweepDeleteErrRollsBack covers a failure part-way through the sweep.
//
// Run deletes each expired permit inside one transaction, and the deferred
// CompleteTransaction decides between COMMIT and ROLLBACK by reading the `err`
// variable. A `:=` on the delete inside the loop redeclared that variable, so a
// mid-loop failure returned with the outer error still nil and the transaction
// committed: the permits deleted before the failure were made permanent, the rest
// were abandoned, and the caller was told the sweep succeeded.
//
// Asserting on completedWith rather than on the delete count is the point: the
// buggy and fixed versions attempt exactly the same deletes and both return at the
// first failure, so no count can tell them apart. The only observable difference is
// the error the transaction is completed with, which is what decides whether the
// partial result is kept.
func (s *SweeperSuite) TestSweepDeleteErrRollsBack() {
	deleteErr := errors.New("cannot delete permit")
	cstore := &QueueTestStore{
		permits: []queue.QueuePermit{
			&fakePermit{permitId: 23},
			&fakePermit{permitId: 24},
		},
		permitDelete: deleteErr,
	}
	q := &DatabaseQueueSweeperTask{
		store:   cstore,
		monitor: &fakeMonitor{},
	}

	q.Run(context.Background())

	s.Require().Equal(1, cstore.completeCalled)
	s.Require().ErrorIs(cstore.completedWith, deleteErr, "a failed permit delete must roll the sweep back, not commit it")
}
