package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// slowDBTrail is a web interface whose login takes delay and refuses the
// first refuse logins.
type slowDBTrail struct {
	delay   time.Duration
	refuse  atomic.Int32
	logins  atomic.Int32
	expired atomic.Bool // the next GET finds the session expired
	session atomic.Int32
}

func (f *slowDBTrail) server(t *testing.T) *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/auth/login", func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(f.delay)
		if f.refuse.Add(-1) >= 0 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		n := f.logins.Add(1)
		f.session.Store(n)
		http.SetCookie(w, &http.Cookie{Name: "bintrail_session", Value: string(rune('a' + n))})
	})
	mux.HandleFunc("GET /api/servers", func(w http.ResponseWriter, r *http.Request) {
		c, err := r.Cookie("bintrail_session")
		if err != nil || c.Value != string(rune('a'+f.session.Load())) || f.expired.Swap(false) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"servers": []dbtrailServer{{ID: "1", Name: "shop"}}})
	})
	s := httptest.NewServer(mux)
	t.Cleanup(s.Close)
	return s
}

func TestSessionSingleFlight(t *testing.T) {
	f := &slowDBTrail{delay: 200 * time.Millisecond}
	c := newDBTrailClient(f.server(t).URL, "admin", "pw")
	var wg sync.WaitGroup
	errs := make(chan error, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := c.servers(context.Background())
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Error(err)
		}
	}
	if n := f.logins.Load(); n != 1 {
		t.Errorf("logins = %d for 10 callers during a slow login, want 1", n)
	}
}

func TestSessionFirstCallerCancelled(t *testing.T) {
	f := &slowDBTrail{delay: 300 * time.Millisecond}
	c := newDBTrailClient(f.server(t).URL, "admin", "pw")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := c.servers(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the first caller: %v", err)
	}
	// The login it started goes on, for whoever comes next.
	if _, err := c.servers(context.Background()); err != nil {
		t.Fatalf("the second caller: %v", err)
	}
	if n := f.logins.Load(); n != 1 {
		t.Errorf("logins = %d, want 1", n)
	}
}

func TestSessionLoginFailsThenRetries(t *testing.T) {
	f := &slowDBTrail{}
	f.refuse.Store(1)
	c := newDBTrailClient(f.server(t).URL, "admin", "pw")
	if _, err := c.servers(context.Background()); !errors.Is(err, errDBTrailLogin) {
		t.Fatalf("refused login: %v", err)
	}
	// A failed login is not kept: the next call logs in again.
	if _, err := c.servers(context.Background()); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if n := f.logins.Load(); n != 1 {
		t.Errorf("successful logins = %d, want 1", n)
	}
}

func TestSessionExpired(t *testing.T) {
	f := &slowDBTrail{}
	c := newDBTrailClient(f.server(t).URL, "admin", "pw")
	if _, err := c.servers(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.expired.Store(true)
	if _, err := c.servers(context.Background()); err != nil {
		t.Fatalf("after the session expired: %v", err)
	}
	if n := f.logins.Load(); n != 2 {
		t.Errorf("logins = %d, want 2", n)
	}
}

// A session the web interface refuses again right after a new login says
// so, not that the login was refused.
func TestSessionRefusedAfterLogin(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/auth/login", func(w http.ResponseWriter, r *http.Request) {
		http.SetCookie(w, &http.Cookie{Name: "bintrail_session", Value: "x"})
	})
	mux.HandleFunc("GET /api/servers", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	})
	s := httptest.NewServer(mux)
	t.Cleanup(s.Close)
	c := newDBTrailClient(s.URL, "admin", "pw")
	if _, err := c.servers(context.Background()); !errors.Is(err, errDBTrailSession) {
		t.Fatalf("got %v", err)
	}
}
