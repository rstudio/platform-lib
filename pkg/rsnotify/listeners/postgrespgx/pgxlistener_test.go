package postgrespgx

// Copyright (C) 2025 by Posit Software, PBC.

import (
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/listenerutils"
	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/notifier"

	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/listener"
)

type PgxNotifySuite struct {
	suite.Suite

	pool     *pgxpool.Pool
	notifier *notifier.Notifier
}

func TestPgxNotifySuite(t *testing.T) {
	suite.Run(t, &PgxNotifySuite{})
}

type TestIPReporter struct {
	Ip string
	// The listener calls IP from its refresh goroutine while the test reads
	// Called, so Called is atomic.
	Called atomic.Int64
}

func (l *TestIPReporter) IP() string {
	l.Called.Add(1)
	return l.Ip
}

type testNotification struct {
	listener.GenericNotification
	Val string
}

type testNotificationAlt struct {
	listener.GenericNotification
	Val  uint64
	Data []string
}

func (s *PgxNotifySuite) SetupSuite() {
	if testing.Short() {
		s.T().Skip("skipping pgx notification tests because -short was provided")
	}

	var err error
	s.pool, err = EphemeralPgxPool("postgres")
	s.Require().NoError(err)

	s.notifier = notifier.NewNotifier(notifier.Args{
		// Since the suite fulfills the Provider interface, we can
		// simply pass the suite as the provider.
		Provider:  s,
		Chunking:  true,
		MaxChunks: 10,
		// Set a small chunk size to make sure we can verify chunking works.
		MaxChunkSize: 90,
	})
}

func (s *PgxNotifySuite) TearDownSuite() {
	if testing.Short() {
		s.T().Skip("skipping pgx notification tests because -short was provided")
	}

	s.pool.Close()
}

func (s *PgxNotifySuite) TestNewPgxListener() {
	matcher := listener.NewMatcher("NotifyType")
	matcher.Register(2, &testNotification{})
	chName := listenerutils.SafeChannelName(s.T().Name())
	ipRep := &TestIPReporter{}
	l := NewPgxListener(PgxListenerArgs{
		Name:       chName,
		Pool:       s.pool,
		Matcher:    matcher,
		IpReporter: ipRep,
	})
	s.Equal(&PgxListener{
		name:        chName,
		pool:        s.pool,
		matcher:     matcher,
		ipReporter:  ipRep,
		notifyCache: make(map[string]map[int][]byte),
	}, l)
}

// This makes the suite fulfill the notifier.Provider interface
func (s *PgxNotifySuite) Notify(ctx context.Context, channel string, msg []byte) error {
	return Notify(channel, msg, s.pool)
}

func (s *PgxNotifySuite) notify(ctx context.Context, channel string, n interface{}) {
	err := s.notifier.Notify(ctx, channel, n)
	s.Require().NoError(err)
}

func (s *PgxNotifySuite) notifyRaw(channel string, message string) {
	err := NotifyRaw(channel, message, s.pool)
	s.Require().NoError(err)
}

func (s *PgxNotifySuite) TestNotificationsNormal() {
	defer leaktest.Check(s.T())()
	ctx := context.Background()

	matcher := listener.NewMatcher("NotifyType")
	matcher.Register(2, &testNotification{})
	matcher.Register(3, &testNotificationAlt{})

	tn := testNotification{
		GenericNotification: listener.GenericNotification{NotifyType: 2},
		Val:                 "test-notification",
	}

	chName := listenerutils.SafeChannelName(s.T().Name())
	ipRep := &TestIPReporter{
		Ip: "0.0.0.0",
	}
	l := NewPgxListener(PgxListenerArgs{
		Name:       chName,
		Pool:       s.pool,
		Matcher:    matcher,
		IpReporter: ipRep,
	})

	// Listen for notifications
	data, errs, err := l.Listen()
	s.Require().NoError(err)
	done := make(chan struct{})
	count1 := 0
	count2 := 0
	go func() {
		defer close(done)
		for {
			select {
			case i := <-data:
				switch m := i.(type) {
				case *testNotification:
					s.Equal("test-notification", m.Val)
					count1++
				case *testNotificationAlt:
					s.Equal(uint64(999), m.Val)
					s.Equal([]string{
						"New York City",
						"Minneapolis",
						"Green Bay",
						"Dallas",
						"San Francisco",
						"Boston",
						"Philadelphia",
					}, m.Data)
					count2++
				}
				if count1 == 2 && count2 == 2 {
					// Return when we've received 2 notifications of *testNotification type
					// and 1 notification of the *testNotificationAlt type
					return
				}
			case e := <-errs:
				slog.Error("error received", "error", e)
				s.Fail("error received", e)
				return
			}
		}
	}()

	// Send some data across the main test channel.
	s.notify(ctx, chName, &tn)
	// Send some data across a different channel. This should not be seen
	s.notify(ctx, "test-wrong-channel", &testNotification{
		GenericNotification: listener.GenericNotification{NotifyType: 2},
		Val:                 "different-test",
	})
	// Send more data across the main test channel.
	s.notify(ctx, chName, &tn)
	// Send data of an alternate type across the main test channel
	s.notify(ctx, chName, &testNotificationAlt{
		GenericNotification: listener.GenericNotification{NotifyType: 3},
		Val:                 999,
		Data: []string{
			"New York City",
			"Minneapolis",
			"Green Bay",
			"Dallas",
			"San Francisco",
			"Boston",
			"Philadelphia",
		},
	})
	// Send a raw chunked message
	rawMsg1 := "" +
		"01/03:254d1bd9-aa29-4116-97e8-e9c302b7dd84\n" +
		`{"NotifyGuid":"","NotifyType": 3,"Val": 999,"Data":[`
	rawMsg2 := "" +
		"02/03:254d1bd9-aa29-4116-97e8-e9c302b7dd84\n" +
		`"New York City","Minneapolis","Green Bay","Dallas",`
	rawMsg3 := "" +
		"03/03:254d1bd9-aa29-4116-97e8-e9c302b7dd84\n" +
		`"San Francisco","Boston","Philadelphia"]}`
	// Send out of order to prove that ordering doesn't matter.
	s.notifyRaw(chName, rawMsg3)
	s.notifyRaw(chName, rawMsg1)
	s.notifyRaw(chName, rawMsg2)

	// Wait for test to complete
	<-done

	// Check IP
	ip := l.IP()
	s.Require().Regexp(`^\d+\.\d+\.\d+\.\d+$`, ip)

	// Clean up
	l.Stop()
	// Can call stop multiple times
	l.Stop()

	// Attempt more notifications after stopping. These should not be received.
	s.notify(ctx, chName, &tn)
	s.Require().NoError(err)
	s.notify(ctx, chName, &tn)
	s.Require().NoError(err)

	// Start again, and listen for more notifications
	data, errs, err = l.Listen()
	s.Require().NoError(err)
	done = make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case i := <-data:
				s.Equal("second-test", i.(*testNotification).Val)
				return
			case e := <-errs:
				slog.Error("error received", "error", e)
				s.Fail("error received", e)
				return
			}
		}
	}()

	// This notification should be received.
	s.notify(ctx, chName, &testNotification{
		GenericNotification: listener.GenericNotification{NotifyType: 2},
		Val:                 "second-test",
	})
	s.Require().NoError(err)

	// Wait for test to complete
	<-done

	// Clean up
	l.Stop()
}

func (s *PgxNotifySuite) TestNotificationsErrors() {
	defer leaktest.Check(s.T())()
	ctx := context.Background()

	matcher := listener.NewMatcher("NotifyType")
	matcher.Register(2, &testNotification{})

	// A notification that is invalid JSON and cannot be unmarshaled
	tnBytesInvalid := "{!"

	// A notification that does not contain the NotifyType field
	tnNoTypeField := struct {
		Value string
	}{
		Value: "test",
	}

	// A notification whose data type field cannot be unmarshalled to a uint8
	tnBytesInvalidTypeData := `{"NotifyType":{"name":"jon"}}`

	// A notification of an unregistered type
	tnWrongType := testNotification{
		GenericNotification: listener.GenericNotification{NotifyType: 4},
		Val:                 "test-notification",
	}

	// A notification with a valid type, but that fails unmarshalling to
	// the expected type. Also chunked to verify that chunked encoding works.
	tnBytesCannotUnmarshal1 := "" +
		"01/02:254d1bd9-aa29-4116-97e8-e9c302b7dd84\n" +
		"{\"NotifyType\":2,\"Val\":{\"is\":\"unexpected_object\""
	tnBytesCannotUnmarshal2 := "" +
		"02/02:254d1bd9-aa29-4116-97e8-e9c302b7dd84\n" +
		"}}"

	// A notification with a chunk whose length is <= the header length.
	// Fails upon parsing the chunk.
	tnBytesChunkHeader1 := "" +
		"01/02:364d1bd9-aa29-4116-97e8-e9c302b7dd84\n" +
		"{\"NotifyType\":2,\"Val\":{\"is\":\"unexpected_object\""
	tnBytesChunkHeader2 := "" +
		"02/02:364d1bd9-aa29-4116-97e8-e9c302b7dd84\n"

	// A notification with chunks with invalid chunk numbers. Fails upon
	// assembling the chunks. These chunks have numbers 02/02 and 03/02
	// instead of 01/02 and 02/02
	tnBytesBadChunkNumbers1 := "" +
		"02/02:424d1bd9-aa29-4116-97e8-e9c302b7dd84\n" +
		"{\"NotifyType\":2,\"Val\":{\"is\":\"unexpected_object\""
	tnBytesBadChunkNumbers2 := "" +
		"03/02:424d1bd9-aa29-4116-97e8-e9c302b7dd84\n" +
		"}}"

	chName := listenerutils.SafeChannelName(s.T().Name())
	ipRep := &TestIPReporter{}
	l := NewPgxListener(PgxListenerArgs{
		Name:       chName,
		Pool:       s.pool,
		Matcher:    matcher,
		IpReporter: ipRep,
	})

	// Listen for notifications
	data, errs, err := l.Listen()
	s.Require().NoError(err)
	done := make(chan struct{})
	counts := make(map[string]bool)
	go func() {
		defer close(done)
		for {
			select {
			case <-data:
				slog.Error("unexpected good data")
				s.Fail("unexpected good data")
				return
			case e := <-errs:
				errStr := e.Error()
				switch {
				case strings.HasPrefix(errStr, "error unmarshalling raw message"):
					counts["firstUnmarshal"] = true
				case strings.HasPrefix(errStr, "message does not contain data type field NotifyType"):
					counts["missingType"] = true
				case strings.HasPrefix(errStr, "error unmarshalling message data type"):
					counts["badType"] = true
				case strings.HasPrefix(errStr, "no matcher type found for 4"):
					counts["noMatcher"] = true
				case strings.HasPrefix(errStr, "error unmarshalling JSON:"):
					counts["secondUnmarshal"] = true
				case strings.HasPrefix(errStr, "error decoding chunk:"):
					counts["decodingChunk"] = true
				case strings.HasPrefix(errStr, "error assembling chunks:"):
					counts["assemblingChunk"] = true
				}
				if len(counts) == 7 {
					return
				}
			}
		}
	}()

	// Send data across the main test channel. All should err.
	s.notifyRaw(chName, tnBytesInvalid)
	s.notify(ctx, chName, &tnNoTypeField)
	s.notifyRaw(chName, tnBytesInvalidTypeData)
	s.notify(ctx, chName, &tnWrongType)
	s.notifyRaw(chName, tnBytesCannotUnmarshal1)
	s.notifyRaw(chName, tnBytesCannotUnmarshal2)
	s.notifyRaw(chName, tnBytesChunkHeader1)
	s.notifyRaw(chName, tnBytesChunkHeader2)
	s.notifyRaw(chName, tnBytesBadChunkNumbers1)
	s.notifyRaw(chName, tnBytesBadChunkNumbers2)

	// Wait for test to complete
	<-done

	// Clean up
	l.Stop()
}

func (s *PgxNotifySuite) TestNotificationsBlock() {
	defer leaktest.Check(s.T())()
	ctx := context.Background()

	matcher := listener.NewMatcher("NotifyType")
	matcher.Register(3, &testNotification{})

	tn := testNotification{
		GenericNotification: listener.GenericNotification{NotifyType: 3},
		Val:                 "test-notification",
	}

	chName := listenerutils.SafeChannelName(s.T().Name())
	ipRep := &TestIPReporter{}
	l := NewPgxListener(PgxListenerArgs{
		Name:       chName,
		Pool:       s.pool,
		Matcher:    matcher,
		IpReporter: ipRep,
		IpRefresh:  time.Millisecond,
	})

	// Listen for notifications
	data, errs, err := l.Listen()
	s.Require().NoError(err)
	done := make(chan struct{})
	count := 0
	blocker := make(chan struct{})
	go func() {
		defer close(done)
		// Block a while before receiving each message
		<-blocker
		slog.Info("Unblocked. Starting to receive.")
		for {
			select {
			case i := <-data:
				s.Equal("test-notification", i.(*testNotification).Val)
				count++
				if count == 100 {
					return
				}
			case e := <-errs:
				slog.Error("error received", "error", e)
				s.Fail("error received", e)
				return
			}
		}
	}()

	// Send some data across the main test channel.
	for i := 0; i < 100; i++ {
		// Send some data across the main test channel.
		s.notify(ctx, chName, &tn)
		// Send some data across a different channel. This should not be seen
		s.notify(ctx, "test-wrong-channel", &testNotification{
			GenericNotification: listener.GenericNotification{NotifyType: 3},
			Val:                 "different-test",
		})
	}

	// Block receiving any notifications until all have been sent
	slog.Info("All messages have been sent")
	close(blocker)

	// Wait for test to complete
	<-done

	// Assert that the IP is being refreshed
	s.Require().Positive(ipRep.Called.Load())

	// Clean up
	l.Stop()
}
