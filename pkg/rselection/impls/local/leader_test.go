package localelection

// Copyright (C) 2022 by RStudio, PBC

import (
	"sync"
	"testing"

	"github.com/fortytw2/leaktest"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rselection"
	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/broadcaster"
	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/listeners/local"
)

type LocalLeaderSuite struct {
	suite.Suite
}

func TestLocalLeaderSuite(t *testing.T) {
	suite.Run(t, &LocalLeaderSuite{})
}

type fakeTaskHandler struct {
	verify chan chan bool
	mutex  sync.RWMutex
}

func (f *fakeTaskHandler) Handle(b broadcaster.Broadcaster) {}

func (f *fakeTaskHandler) Register(name string, task rselection.Task) {}

func (f *fakeTaskHandler) Stop() {}

func (f *fakeTaskHandler) Verify() <-chan chan bool {
	return f.verify
}

func (s *LocalLeaderSuite) TestLead() {
	defer leaktest.Check(s.T())()

	lf := local.NewListenerProvider(local.ListenerProviderArgs{})
	l := lf.New(s.T().Name())
	defer l.Stop()
	awbStop := make(chan bool)
	awb, err := broadcaster.NewNotificationBroadcaster(l, awbStop)
	s.Require().NoError(err)
	defer func() {
		awbStop <- true
	}()

	verify := make(chan chan bool)
	taskHandler := &fakeTaskHandler{
		verify: verify,
	}
	stop := make(chan bool)
	sl := NewLocalLeader(LocalLeaderConfig{
		Broadcaster: awb,
		TaskHandler: taskHandler,
		StopChannel: stop,
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		err := sl.Lead()
		s.Require().NoError(err)
	}()

	// Wait for verify channel to be ready
	for {
		if func() bool {
			taskHandler.mutex.RLock()
			defer taskHandler.mutex.RUnlock()
			if taskHandler.verify != nil {
				return true
			}
			return false
		}() {
			break
		}
	}

	// Verification always returns true
	vCh := make(chan bool)
	taskHandler.verify <- vCh
	result := <-vCh
	s.Require().True(result)

	close(stop)
	<-done
}
