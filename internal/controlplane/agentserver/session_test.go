package agentserver

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestHeartbeatExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := New(Config{})
		defer s.Shutdown()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ch := make(chan *agentv1.LinkMsg)
		s.preRegisterConnection("host", "peer", ch, ctx, cancel)
		errCh := make(chan error, 1)
		go func() { errCh <- s.waitForSession(ctx, "host", ch, nil, 90*time.Second) }()
		synctest.Wait()
		time.Sleep(time.Minute)
		if err := s.handleStatus(&agentv1.Status{}, "host", "peer", ch); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute)
		if err := s.handleStatus(&agentv1.Status{}, "host", "old", make(chan *agentv1.LinkMsg)); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		if err := <-errCh; status.Code(err) != codes.DeadlineExceeded || time.Since(start) != 30*time.Second {
			t.Fatal("unexpected expiry", err, time.Since(start))
		}
	})
}
