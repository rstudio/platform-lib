package local

// Copyright (C) 2022 by RStudio, PBC.

import (
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/listener"
)

type LocalNotifySuite struct {
	suite.Suite
}

func TestLocalNotifySuite(t *testing.T) {
	suite.Run(t, &LocalNotifySuite{})
}

func (s *LocalNotifySuite) TestNewLocalListener() {
	f := NewListenerProvider(ListenerProviderArgs{})
	l := f.New("test-a")
	s.Len(l.guid, 36)
	l.guid = ""
	s.Equal(&Listener{
		name:     "test-a",
		provider: f,
	}, l)
}

func (s *LocalNotifySuite) TestNotifications() {
	defer leaktest.Check(s.T())()

	f := NewListenerProvider(ListenerProviderArgs{})
	l := f.New("test-a")

	tn := listener.TestNotification{
		Val: "test-notification",
	}

	// Listen for notifications
	data, errs, err := l.Listen()
	s.Require().NoError(err)
	done := make(chan struct{})
	count := 0
	var testError error
	go func() {
		defer close(done)
		for {
			select {
			case i := <-data:
				if i.(*listener.TestNotification).Val != "test-notification" {
					testError = fmt.Errorf("invalid value received: %s", i.(*listener.TestNotification).Val)
					return
				}
				count++
				if count == 2 {
					return
				}
			case e := <-errs:
				slog.Error("error received", "error", e)
				testError = e
				return
			}
		}
	}()

	// Send some data across the main test channel.
	f.Notify("test-a", &tn)
	// Send some data across a different channel. This should not be seen
	f.Notify("test-bb", &listener.TestNotification{Val: "different-test"})
	// Send more data across the main test channel.
	f.Notify("test-a", &tn)

	// Wait for test to complete
	<-done
	s.Require().Nil(testError)

	// Clean up
	l.Stop()
	// Can call stop multiple times
	l.Stop()

	// Attempt more notifications after stopping. These should not be received.
	f.Notify("test-a", &tn)
	s.Require().NoError(err)
	f.Notify("test-a", &tn)
	s.Require().NoError(err)

	// Start again, and listen for more notifications
	data, errs, err = l.Listen()
	s.Require().NoError(err)

	// Start another listener
	l2 := f.New("test-bb")
	data2, errs2, err := l2.Listen()

	// List for events on the "test-a" channel
	done = make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case i := <-data:
				s.Equal("second-test", i.(*listener.TestNotification).Val)
				return
			case e := <-errs:
				slog.Error("error received", "error", e)
				s.Fail("error received", e)
				return
			}
		}
	}()

	// List for events on the "test-bb" channel
	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		for {
			select {
			case i := <-data2:
				s.Equal("second-test-bb", i.(*listener.TestNotification).Val)
				return
			case e := <-errs2:
				slog.Error("error received", "error", e)
				s.Fail("error received", e)
				return
			}
		}
	}()

	// This notification should be received.
	f.Notify("test-a", &listener.TestNotification{Val: "second-test"})
	s.Require().NoError(err)

	// This notification should not be received.
	f.Notify("test-zz", &listener.TestNotification{Val: "second-test-not-received"})
	s.Require().NoError(err)

	// This notification should be received.
	f.Notify("test-bb", &listener.TestNotification{Val: "second-test-bb"})
	s.Require().NoError(err)

	// Wait for tests to complete
	<-done
	<-done2

	// Clean up
	s.Require().Len(f.listeners, 2)
	l.Stop()
	s.Require().Len(f.listeners, 1)
	l2.Stop()

	s.Require().Len(f.listeners, 0)
}

func (s *LocalNotifySuite) TestNotificationsBlock() {
	defer leaktest.Check(s.T())()

	f := NewListenerProvider(ListenerProviderArgs{})
	l := f.New("test-a")

	tn := listener.TestNotification{
		Val: "test-notification",
	}

	// Listen for notifications
	data, errs, err := l.Listen()
	s.Require().NoError(err)
	done := make(chan struct{})
	count := 0
	var testError error
	blocker := make(chan struct{})
	go func() {
		defer close(done)
		// Block a while before receiving each message
		<-blocker
		slog.Info("Unblocked. Starting to receive.")
		for {
			select {
			case i := <-data:
				if i.(*listener.TestNotification).Val != "test-notification" {
					testError = fmt.Errorf("invalid value received: %s", i.(*listener.TestNotification).Val)
					return
				}
				count++
				if count == 100 {
					return
				}
			case e := <-errs:
				slog.Error("error received", "error", e)
				testError = e
				return
			}
		}
	}()

	// Send some data across the main test channel.
	for i := 0; i < 100; i++ {
		f.Notify("test-a", &tn)
		// Send some data across a different channel. This should not be seen
		f.Notify("test-bb", &listener.TestNotification{Val: "different-test"})
	}

	// Block receiving any notifications until all have been sent
	slog.Info("All messages have been sent")
	s.Require().Len(f.listeners, 1)
	close(blocker)

	// Wait for test to complete
	<-done
	s.Require().Nil(testError)

	// Clean up
	l.Stop()

	s.Require().Len(f.listeners, 0)
}

func (s *LocalNotifySuite) TestNotificationsErrs() {
	defer leaktest.Check(s.T())()

	f := NewListenerProvider(ListenerProviderArgs{})
	l := f.New("test-a")

	tn := listener.TestNotification{
		Val: "test-notification",
	}

	// Listen for notifications
	data, errs, err := l.Listen()
	s.Require().NoError(err)
	done := make(chan struct{})
	count := 0
	errCount := 0
	var testError error
	blocker := make(chan struct{})
	go func() {
		defer close(done)
		// Block a while before receiving each message
		<-blocker
		slog.Info("Unblocked. Starting to receive.")
		for {
			select {
			case i := <-data:
				if i.(*listener.TestNotification).Val != "test-notification" {
					testError = fmt.Errorf("invalid value received: %s", i.(*listener.TestNotification).Val)
					return
				}
				count++
			case e := <-errs:
				slog.Error("error received", "error", e)
				if e.Error() != "a notification must be of type listener.Notification" {
					testError = fmt.Errorf("invalid error received: %s", e.Error())
					return
				}
				errCount++
				return
			}
			if count == 1 && errCount == 1 {
				return
			}
		}
	}()

	// Send some data across the main test channel.
	f.Notify("test-a", &tn)
	f.Notify("test-a", struct{ name string }{"testA"})

	// Block receiving any notifications until all have been sent
	slog.Info("All messages have been sent")
	close(blocker)

	// Wait for test to complete
	<-done
	s.Require().Nil(testError)

	// Clean up
	l.Stop()

	s.Require().Len(f.listeners, 0)
}

func (s *LocalNotifySuite) TestNotificationsDeadlockOnClose() {
	defer leaktest.Check(s.T())()

	// When handling addressed queue work, there's a chance that `PollAddress`
	// may find the completed work before a notification is received that the
	// work is complete. When this happens, then we call `addressListener.Stop()`
	// to close the listener. If the notification that work is received is
	// received by the listener but can't be sent to the `items` channel before
	// we stop listening, a deadlock can occur. This test was introduced to
	// catch the deadlock and ensure that we don't regress.

	f := NewListenerProvider(ListenerProviderArgs{})
	// Shorten timeout
	f.notifyTimeout = 50 * time.Millisecond
	l := f.New("test-deadlock")

	// We won't start selecting on the channels in l.wait() until `starter` is
	// notified
	starter := make(chan struct{})
	l.deferredStart = starter

	tn := listener.TestNotification{
		Val: "test-notification",
	}

	// Start listening
	_, _, err := l.Listen()
	s.Require().NoError(err)

	// Send some data across the main test channel. Do this in a separate goroutine
	// so it doesn't block. Since we have not yet notified/closed `starter` (see
	// a few lines above), the `Notify` call will block.
	done := make(chan struct{})
	var testError error
	go func() {
		defer close(done)
		slog.Info("ready to notify")
		f.Notify("test-deadlock", &tn)
		slog.Info("done notifying")
	}()

	// Stop the channel. This will block until we start listening, below. The idea
	// here is to stop the channel before the listener has a chance to receive the
	// notification we've sent.
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		l.Stop()
	}()

	// Now that the channel is being stopped, tell the listener it's time to listen.
	// Since we're stopping the channel, the notification attempt should time out and
	// be re-attempted. However, the listener is gone by the second attempt and isn't
	// retried.
	slog.Info("notifying start channel that wait can proceed")
	close(starter)

	// Make sure we know we stopped
	<-stopped
	s.Require().Len(f.listeners, 0)
	slog.Info("Stop completed. No listeners")

	// Finally, wait for the notification to complete. The timeout/retry mechanism
	// ensures that we don't block here forever.
	<-done
	s.Require().Nil(testError)
}
