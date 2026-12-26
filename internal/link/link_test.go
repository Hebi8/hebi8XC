package link

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/roster"
	"github.com/Hebi8/hebi8XC/internal/sshkey"
)

type side struct {
	auth   *Auth
	roster *roster.File
}

func (s *side) pub() ed25519.PublicKey { return s.auth.Key.Public().(ed25519.PublicKey) }

func newSide(t *testing.T) *side {
	t.Helper()
	_, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	r, err := roster.OpenFile(filepath.Join(t.TempDir(), "trusted_keys"))
	if err != nil {
		t.Fatal(err)
	}
	return &side{auth: &Auth{Key: key, Roster: r, User: "me"}, roster: r}
}

func (s *side) trust(t *testing.T, other *side) {
	t.Helper()
	if _, err := s.roster.Add(other.pub(), ""); err != nil {
		t.Fatal(err)
	}
}

// serve starts s as a server on loopback and returns its address. Besides
// any extra routes it answers GET /whoami with the caller's key.
func (s *side) serve(t *testing.T, routes ...func(*http.ServeMux)) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /whoami", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(PeerKey(r))
	})
	for _, add := range routes {
		add(mux)
	}
	srv, err := NewServer(s.auth, mux)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.ServeTLS(ln, "", "")
	t.Cleanup(func() { srv.Close() })
	return ln.Addr().String()
}

func (s *side) call(t *testing.T, addr, method, path string, in, out any) error {
	t.Helper()
	c, err := NewClient(s.auth)
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Call(context.Background(), addr, method, path, in, out)
	return err
}

func (s *side) whoami(t *testing.T, addr string) (seenAs, peer ed25519.PublicKey, err error) {
	t.Helper()
	c, err := NewClient(s.auth)
	if err != nil {
		t.Fatal(err)
	}
	peer, err = c.Call(context.Background(), addr, "GET", "/whoami", nil, &seenAs)
	return seenAs, peer, err
}

func TestMutualTrustConnects(t *testing.T) {
	a, b := newSide(t), newSide(t)
	a.trust(t, b)
	b.trust(t, a)

	seenAs, peer, err := a.whoami(t, b.serve(t))
	if err != nil {
		t.Fatal(err)
	}
	if !peer.Equal(b.pub()) {
		t.Error("client did not learn the server's key")
	}
	if !seenAs.Equal(a.pub()) {
		t.Error("server did not learn the client's key")
	}
}

func TestClientRejectsServerMissingFromRoster(t *testing.T) {
	a, b := newSide(t), newSide(t)
	b.trust(t, a)

	_, peer, err := a.whoami(t, b.serve(t))
	var untrusted *UntrustedError
	if !errors.As(err, &untrusted) {
		t.Fatalf("err = %v, want UntrustedError", err)
	}
	if !untrusted.Key.Equal(b.pub()) {
		t.Error("UntrustedError does not carry the server's key")
	}
	if peer != nil {
		t.Error("an untrusted peer was reported as authenticated")
	}
}

// One-way trust is not enough: a trusts b, but b's roster does not list a.
func TestServerRejectsClientMissingFromRoster(t *testing.T) {
	a, b := newSide(t), newSide(t)
	a.trust(t, b)

	_, peer, err := a.whoami(t, b.serve(t))
	if !errors.Is(err, ErrRejected) {
		t.Fatalf("err = %v, want ErrRejected", err)
	}
	if !peer.Equal(b.pub()) {
		t.Error("the rejecting peer should still be identified")
	}
}

func TestNeitherTrustsFails(t *testing.T) {
	a, b := newSide(t), newSide(t)
	if _, _, err := a.whoami(t, b.serve(t)); err == nil {
		t.Fatal("strangers connected")
	}
}

// A client whose certificate key is not the one it can sign with never gets
// as far as the roster check.
func TestClientMustHoldThePrivateKey(t *testing.T) {
	a, b, thief := newSide(t), newSide(t), newSide(t)
	a.trust(t, b)
	b.trust(t, a)
	thief.trust(t, b)
	addr := b.serve(t)

	// The thief presents a's certificate but signs with its own key.
	stolen, err := selfSigned(a.auth.Key)
	if err != nil {
		t.Fatal(err)
	}
	stolen.PrivateKey = thief.auth.Key
	c, err := NewClient(thief.auth)
	if err != nil {
		t.Fatal(err)
	}
	c.cfg.Certificates[0] = stolen

	var seenAs ed25519.PublicKey
	if _, err := c.Call(context.Background(), addr, "GET", "/whoami", nil, &seenAs); err == nil {
		t.Fatal("server accepted a certificate without proof of its private key")
	}
}

func TestRemovingAKeyTakesEffectOnTheNextCall(t *testing.T) {
	a, b := newSide(t), newSide(t)
	a.trust(t, b)
	b.trust(t, a)
	addr := b.serve(t)

	if _, _, err := a.whoami(t, addr); err != nil {
		t.Fatal(err)
	}
	if _, err := b.roster.Remove(sshkeyOf(a)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := a.whoami(t, addr); !errors.Is(err, ErrRejected) {
		t.Fatalf("err = %v, want ErrRejected after removal", err)
	}
}

func sshkeyOf(s *side) string { return sshkey.Marshal(s.pub()) }

// A trusted node must not be able to hand the call to someone else: the
// answer of a redirect target would arrive under the trusted node's key.
func TestRedirectsAreNotFollowed(t *testing.T) {
	a, b := newSide(t), newSide(t)
	a.trust(t, b)
	b.trust(t, a)

	var hits atomic.Int32
	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Write([]byte(`"forged"`))
	}))
	defer plain.Close()

	addr := b.serve(t, func(mux *http.ServeMux) {
		mux.HandleFunc("POST /moved", func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, plain.URL, http.StatusTemporaryRedirect)
		})
	})

	var out string
	err := a.call(t, addr, "POST", "/moved", "hello", &out)
	if err == nil || !strings.Contains(err.Error(), "307") {
		t.Errorf("err = %v, want the 307 reported as a failure", err)
	}
	if out != "" || hits.Load() != 0 {
		t.Errorf("redirect was followed: answer %q, %d requests reached the target", out, hits.Load())
	}
}

func TestMessagesAreCapped(t *testing.T) {
	a, b := newSide(t), newSide(t)
	a.trust(t, b)
	b.trust(t, a)
	big := strings.Repeat("x", MaxMessage)

	var received atomic.Int64
	addr := b.serve(t, func(mux *http.ServeMux) {
		mux.HandleFunc("POST /echo", func(w http.ResponseWriter, r *http.Request) {
			var in string
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			received.Store(int64(len(in)))
			json.NewEncoder(w).Encode(in)
		})
		mux.HandleFunc("GET /big", func(w http.ResponseWriter, r *http.Request) {
			json.NewEncoder(w).Encode(big)
		})
	})

	var out string
	if err := a.call(t, addr, "POST", "/echo", "small", &out); err != nil || out != "small" {
		t.Fatalf("small message: %q, %v", out, err)
	}
	if err := a.call(t, addr, "POST", "/echo", big, &out); err == nil {
		t.Error("server accepted a request body over MaxMessage")
	}
	if received.Load() == int64(len(big)) {
		t.Error("server read the whole oversized body")
	}
	if err := a.call(t, addr, "GET", "/big", nil, &out); err == nil {
		t.Error("client accepted a reply over MaxMessage")
	}
}

// A trusted peer that just hangs up is a broken connection, not a refusal:
// telling the user to fix the roster would send them the wrong way.
func TestDroppedConnectionIsNotARefusal(t *testing.T) {
	a, b := newSide(t), newSide(t)
	a.trust(t, b)
	b.trust(t, a)
	addr := b.serve(t, func(mux *http.ServeMux) {
		mux.HandleFunc("GET /drop", func(w http.ResponseWriter, r *http.Request) {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			conn.Close()
		})
	})

	var out string
	err := a.call(t, addr, "GET", "/drop", nil, &out)
	if err == nil || errors.Is(err, ErrRejected) {
		t.Errorf("err = %v, want a plain connection failure", err)
	}
}

func TestArchivePushBodyLimit(t *testing.T) {
	a, b, stranger := newSide(t), newSide(t), newSide(t)
	a.trust(t, b)
	b.trust(t, a)
	stranger.trust(t, b)

	medium := strings.Repeat("p", MaxMessage*2)
	large := strings.Repeat("p", 3<<20) // > 2 MiB, <= MaxPushMessage (8 MiB)
	oversized := strings.Repeat("p", MaxPushMessage+1024)

	var received atomic.Int64
	addr := b.serve(t, func(mux *http.ServeMux) {
		mux.HandleFunc("POST /v1/archive/push/test", func(w http.ResponseWriter, r *http.Request) {
			var in string
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
				http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
				return
			}
			received.Store(int64(len(in)))
			json.NewEncoder(w).Encode("ok")
		})
		mux.HandleFunc("POST /other", func(w http.ResponseWriter, r *http.Request) {
			var in string
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			json.NewEncoder(w).Encode("ok")
		})
	})

	var out string
	if err := a.call(t, addr, "POST", "/v1/archive/push/test", medium, &out); err != nil || out != "ok" {
		t.Fatalf("push route rejected body between MaxMessage and MaxPushMessage: out=%q err=%v", out, err)
	}
	if received.Load() != int64(len(medium)) {
		t.Fatalf("received %d bytes, want %d", received.Load(), len(medium))
	}
	if err := a.call(t, addr, "POST", "/v1/archive/push/test", large, &out); err != nil || out != "ok" {
		t.Fatalf("push route rejected 3 MiB body under MaxPushMessage: out=%q err=%v", out, err)
	}
	if received.Load() != int64(len(large)) {
		t.Fatalf("received %d bytes, want %d", received.Load(), len(large))
	}
	if err := a.call(t, addr, "POST", "/other", medium, &out); err == nil {
		t.Fatal("non-push route accepted body over MaxMessage")
	}
	if err := a.call(t, addr, "POST", "/v1/archive/push/test", oversized, &out); err == nil {
		t.Fatal("push route accepted body over MaxPushMessage")
	}
	if err := stranger.call(t, addr, "POST", "/v1/archive/push/test", "small", &out); !errors.Is(err, ErrRejected) {
		t.Fatalf("untrusted caller on push route: err = %v, want ErrRejected", err)
	}
	received.Store(0)
	if err := stranger.call(t, addr, "POST", "/v1/archive/push/test", medium, &out); err == nil {
		t.Fatal("untrusted caller succeeded on push route with large body")
	}
	if received.Load() != 0 {
		t.Fatalf("untrusted caller reached push handler and delivered %d bytes", received.Load())
	}
}

func TestCallCancelMidHandshakeNoRace(t *testing.T) {
	a, b := newSide(t), newSide(t)
	a.trust(t, b)
	b.trust(t, a)
	addr := b.serve(t)

	for i := 0; i < 20; i++ {
		c, err := NewClient(a.auth)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		verify := c.cfg.VerifyConnection
		c.cfg.VerifyConnection = func(cs tls.ConnectionState) error {
			// Cancel just before client.go stores trusted so hc.Do can return
			// concurrently with the background addTLS goroutine.
			cancel()
			return verify(cs)
		}
		var out ed25519.PublicKey
		_, _ = c.Call(ctx, addr, "GET", "/whoami", nil, &out)
		cancel()
	}
}

type deadlineRecorder struct {
	*httptest.ResponseRecorder
	calls    int
	deadline time.Time
}

func (d *deadlineRecorder) SetReadDeadline(t time.Time) error {
	d.calls++
	d.deadline = t
	return nil
}

func TestArchivePushMessagesExtendsReadDeadline(t *testing.T) {
	a, b, stranger := newSide(t), newSide(t), newSide(t)
	a.trust(t, b)
	b.trust(t, a)
	stranger.trust(t, b)

	aCert, err := selfSigned(a.auth.Key)
	if err != nil {
		t.Fatal(err)
	}
	strangerCert, err := selfSigned(stranger.auth.Key)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name         string
		method       string
		path         string
		cert         tls.Certificate
		wantStatus   int
		wantDeadline bool
	}{
		{"trusted push messages", http.MethodPost, "/v1/archive/push/messages", aCert, http.StatusOK, true},
		{"trusted get push messages", http.MethodGet, "/v1/archive/push/messages", aCert, http.StatusOK, false},
		{"trusted push sessions", http.MethodPost, "/v1/archive/push/sessions", aCert, http.StatusOK, false},
		{"trusted hello", http.MethodPost, "/v1/hello", aCert, http.StatusOK, false},
		{"untrusted push messages", http.MethodPost, "/v1/archive/push/messages", strangerCert, http.StatusForbidden, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
			var sawDeadlineInNext bool
			h := b.auth.requireTrusted(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				sawDeadlineInNext = rec.calls > 0
				w.WriteHeader(http.StatusOK)
			}))
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader("{}"))
			req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{tc.cert.Leaf}}
			if req.TLS.PeerCertificates[0] == nil {
				parsed, err := x509.ParseCertificate(tc.cert.Certificate[0])
				if err != nil {
					t.Fatal(err)
				}
				req.TLS.PeerCertificates[0] = parsed
			}

			before := time.Now()
			h.ServeHTTP(rec, req)
			after := time.Now()

			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d", rec.Code, tc.wantStatus)
			}
			if tc.wantDeadline {
				if rec.calls != 1 || !sawDeadlineInNext {
					t.Fatalf("SetReadDeadline calls = %d, sawInNext = %v; want 1 before next", rec.calls, sawDeadlineInNext)
				}
				minWant := before.Add(archivePushReadTimeout)
				maxWant := after.Add(archivePushReadTimeout)
				if rec.deadline.Before(minWant) || rec.deadline.After(maxWant) {
					t.Fatalf("deadline = %v, want within [%v, %v]", rec.deadline, minWant, maxWant)
				}
			} else if rec.calls != 0 {
				t.Fatalf("SetReadDeadline unexpectedly called %d times", rec.calls)
			}
		})
	}

	// Verify live loopback TLS 1.3 connection supports ResponseController.SetReadDeadline.
	var ctrlErr atomic.Value
	addr := b.serve(t, func(mux *http.ServeMux) {
		mux.HandleFunc("POST /v1/archive/push/messages", func(w http.ResponseWriter, r *http.Request) {
			if err := http.NewResponseController(w).SetReadDeadline(time.Now().Add(archivePushReadTimeout)); err != nil {
				ctrlErr.Store(err)
			}
			var in string
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			json.NewEncoder(w).Encode("ok")
		})
	})
	var out string
	if err := a.call(t, addr, http.MethodPost, "/v1/archive/push/messages", "payload", &out); err != nil || out != "ok" {
		t.Fatalf("live push messages call: out=%q err=%v", out, err)
	}
	if v := ctrlErr.Load(); v != nil {
		t.Fatalf("ResponseController.SetReadDeadline failed on live TLS server: %v", v)
	}
}
