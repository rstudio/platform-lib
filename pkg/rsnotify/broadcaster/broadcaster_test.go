package broadcaster

// Copyright (C) 2022 by RStudio, PBC.

import (
	"sync"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/listener"
)

type BroadcasterSuite struct {
	suite.Suite
}

func TestBroadcasterSuite(t *testing.T) {
	suite.Run(t, &BroadcasterSuite{})
}

type FakeListener struct {
	items chan listener.Notification
	errs  chan error
	err   error
	ip    string
}

func (f *FakeListener) Listen() (items chan listener.Notification, errs chan error, err error) {
	return f.items, f.errs, f.err
}

func (f *FakeListener) Stop() {
	close(f.items)
	close(f.errs)
}

func (f *FakeListener) IP() string {
	return f.ip
}

func (s *BroadcasterSuite) TestNewNotificationBroadcaster() {
	items := make(chan listener.Notification)
	errs := make(chan error)
	l := &FakeListener{
		items: items,
		errs:  errs,
	}
	stop := make(chan bool)
	b, err := NewNotificationBroadcaster(l, stop)
	s.NoError(err)
	s.Equal(l, b.listener)
	s.NotNil(b.subscribe)
	s.NotNil(b.unsubscribe)
	s.Equal(items, b.msgs)
	s.Equal(errs, b.errs)
	s.Equal(stop, b.stopSignal)
}

func (s *BroadcasterSuite) TestBroadcast() {
	defer leaktest.Check(s.T())()

	items := make(chan listener.Notification)
	errs := make(chan error)
	l := &FakeListener{
		items: items,
		errs:  errs,
	}
	stop := make(chan bool)
	b, err := NewNotificationBroadcaster(l, stop)
	s.NoError(err)

	l1 := b.Subscribe(1)
	l2 := b.Subscribe(1)
	l3 := b.Subscribe(1)

	tn := &listener.TestNotification{
		Val:     "test",
		GuidVal: "someguid",
	}

	wg := &sync.WaitGroup{}
	wg.Add(3)
	var n1, n2, n3 *listener.TestNotification
	go func() {
		n := <-l1
		n1 = n.(*listener.TestNotification)
		wg.Done()
	}()
	go func() {
		n := <-l2
		n2 = n.(*listener.TestNotification)
		wg.Done()
	}()
	go func() {
		n := <-l3
		n3 = n.(*listener.TestNotification)
		wg.Done()
	}()

	// One notification
	items <- tn

	// Wait for all receipts
	wg.Wait()

	// The singular notification should have been received on all channels
	s.Require().Equal(tn, n1)
	s.Require().Equal(tn, n2)
	s.Require().Equal(tn, n3)

	// Unsubscribe
	b.Unsubscribe(l1)
	b.Unsubscribe(l2)
	b.Unsubscribe(l3)

	// Close listener
	l.Stop()
}

func (s *BroadcasterSuite) TestBroadcastOne() {
	defer leaktest.Check(s.T())()

	items := make(chan listener.Notification)
	errs := make(chan error)
	l := &FakeListener{
		items: items,
		errs:  errs,
	}
	stop := make(chan bool)
	b, err := NewNotificationBroadcaster(l, stop)
	s.NoError(err)

	l1 := b.SubscribeOne(1, func(n listener.Notification) bool {
		val := n.(*listener.TestNotification).Val == "test2"
		return val
	})

	tn := &listener.TestNotification{
		Val:     "test",
		GuidVal: "someguid",
	}
	tn2 := &listener.TestNotification{
		Val:     "test2",
		GuidVal: "someguid",
	}

	wg := &sync.WaitGroup{}
	wg.Add(1)
	var n1 *listener.TestNotification
	go func() {
		n := <-l1
		n1 = n.(*listener.TestNotification)
		wg.Done()
	}()

	// One notification
	items <- tn

	// One targeted notification
	items <- tn2

	// Subsequent send ignored
	items <- tn2

	// Wait for all receipts
	wg.Wait()

	// The singular notification should have been received on all channels
	s.Require().Equal(tn2, n1)

	// Close listener
	l.Stop()
}

// Validate that a broadcaster is stopped (closing its output channels) when its input channel closes.
func (s *BroadcasterSuite) TestBroadcasterStop() {
	defer leaktest.Check(s.T())()

	items := make(chan listener.Notification)
	errs := make(chan error)
	l := &FakeListener{
		items: items,
		errs:  errs,
	}
	tn := &listener.TestNotification{
		Val:     "value",
		GuidVal: "myguid",
	}
	stop := make(chan bool)
	b, err := NewNotificationBroadcaster(l, stop)
	s.NoError(err)

	ch1 := b.Subscribe(1)

	// Notify
	items <- tn
	me := <-ch1
	s.Equal(tn, me)

	// Close the main channel
	close(items)
	_, more := <-ch1
	s.False(more)
}

func (s *BroadcasterSuite) TestBroadcasterIP() {
	b := &NotificationBroadcaster{}
	s.Require().Equal("", b.IP())

	b.listener = &FakeListener{
		ip: "10.16.17.18",
	}
	s.Require().Equal("10.16.17.18", b.IP())
}

// TestUnsubscribeAfterStop verifies that Unsubscribe does not block when called
// after the broadcaster has stopped. This was a bug where the send to the
// unsubscribe channel would block forever if the broadcast loop had exited.
func (s *BroadcasterSuite) TestUnsubscribeAfterStop() {
	defer leaktest.Check(s.T())()

	items := make(chan listener.Notification)
	errs := make(chan error)
	l := &FakeListener{
		items: items,
		errs:  errs,
	}
	stop := make(chan bool)
	b, err := NewNotificationBroadcaster(l, stop)
	s.NoError(err)

	// Subscribe to get a channel
	ch := b.Subscribe(1)

	// Stop the broadcaster by signaling the stop channel
	stop <- true

	// Wait for the broadcaster to fully stop (stopSignal is closed on exit)
	<-b.stopSignal

	// Now call Unsubscribe after the broadcaster has stopped.
	// This should NOT block - it should return immediately.
	done := make(chan struct{})
	go func() {
		b.Unsubscribe(ch)
		close(done)
	}()

	// If Unsubscribe blocks, this will timeout
	select {
	case <-done:
		// Success - Unsubscribe returned
	case <-time.After(time.Second):
		s.T().Fatal("Unsubscribe blocked after broadcaster stopped")
	}
}

// TestSubscribeAfterStop verifies that Subscribe does not block when called
// after the broadcaster has stopped, returns nil, and that calling Unsubscribe
// on the nil channel does not leak goroutines.
func (s *BroadcasterSuite) TestSubscribeAfterStop() {
	defer leaktest.Check(s.T())()

	items := make(chan listener.Notification)
	errs := make(chan error)
	l := &FakeListener{
		items: items,
		errs:  errs,
	}
	stop := make(chan bool)
	b, err := NewNotificationBroadcaster(l, stop)
	s.NoError(err)

	// Stop the broadcaster by signaling the stop channel
	stop <- true

	// Wait for the broadcaster to fully stop (stopSignal is closed on exit)
	<-b.stopSignal

	// Now call Subscribe after the broadcaster has stopped.
	// This should NOT block and should return nil.
	done := make(chan struct{})
	var ch <-chan listener.Notification
	go func() {
		ch = b.Subscribe(1)
		close(done)
	}()

	// If Subscribe blocks, this will timeout
	select {
	case <-done:
		// Success - Subscribe returned
		s.Require().Nil(ch)
	case <-time.After(time.Second):
		s.T().Fatal("Subscribe blocked after broadcaster stopped")
	}

	// Unsubscribe(nil) should not block or leak goroutines
	b.Unsubscribe(ch)

	// Also test SubscribeOne
	done2 := make(chan struct{})
	var ch2 <-chan listener.Notification
	go func() {
		ch2 = b.SubscribeOne(1, func(n listener.Notification) bool { return true })
		close(done2)
	}()

	select {
	case <-done2:
		s.Require().Nil(ch2)
	case <-time.After(time.Second):
		s.T().Fatal("SubscribeOne blocked after broadcaster stopped")
	}

	// Unsubscribe(nil) should not block or leak goroutines
	b.Unsubscribe(ch2)
}

// TestStopDuringSubscribe verifies that a stop sent while Subscribe and
// Unsubscribe calls are in flight still reaches the broadcast loop, which
// acks it by closing the stop channel.
func (s *BroadcasterSuite) TestStopDuringSubscribe() {
	for trial := 0; trial < 10; trial++ {
		l := &FakeListener{
			items: make(chan listener.Notification),
			errs:  make(chan error),
		}
		stop := make(chan bool)
		b, err := NewNotificationBroadcaster(l, stop)
		s.Require().NoError(err)

		quit := make(chan struct{})
		wg := &sync.WaitGroup{}
		for i := 0; i < 50; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-quit:
						return
					default:
					}
					b.Unsubscribe(b.Subscribe(1))
					b.Unsubscribe(b.SubscribeOne(1, func(n listener.Notification) bool { return true }))
				}
			}()
		}

		stop <- true
		select {
		case <-stop:
			// Success - the broadcast loop received the stop and closed the channel.
		case <-time.After(time.Second):
			s.T().Fatalf("trial %d: broadcaster did not ack stop; a subscriber took the stop signal", trial)
		}
		close(quit)
		wg.Wait()
	}
}
