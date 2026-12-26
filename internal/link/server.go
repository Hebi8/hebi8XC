package link

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/Hebi8/hebi8XC/internal/roster"
)

type peerKeyCtx struct{}

// PeerKey returns the authenticated public key of the node that sent r.
func PeerKey(r *http.Request) ed25519.PublicKey {
	key, _ := r.Context().Value(peerKeyCtx{}).(ed25519.PublicKey)
	return key
}

// WithPeerKey attaches a peer public key to ctx. NewServer always sets it from
// the verified TLS client certificate; this helper exists for in-process tests.
func WithPeerKey(ctx context.Context, key ed25519.PublicKey) context.Context {
	return context.WithValue(ctx, peerKeyCtx{}, key)
}

// NewServer returns an HTTP server that only lets roster members reach h.
// Start it with ServeTLS(listener, "", "").
func NewServer(a *Auth, h http.Handler) (*http.Server, error) {
	cfg, err := a.tlsConfig()
	if err != nil {
		return nil, err
	}
	return &http.Server{
		Handler:           a.requireTrusted(h),
		TLSConfig:         cfg,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second, // headers and body
		ErrorLog:          log.New(handshakeFilter{os.Stderr}, "", log.LstdFlags),
	}, nil
}

// archivePushReadTimeout extends the server read deadline for large
// cross-continent POST /v1/archive/push/messages uploads after roster
// authentication succeeds.
const archivePushReadTimeout = 2 * time.Minute

// requireTrusted re-checks the roster on every request, so removing a key
// also cuts off connections that were opened while it was still trusted. It
// also caps the request body at MaxMessage (or MaxPushMessage for archive push
// endpoints) and extends the read deadline for POST /v1/archive/push/messages.
func (a *Auth) requireTrusted(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, err := peerKey(*r.TLS)
		if err != nil || !roster.Trusts(a.Roster, a.User, key) {
			http.Error(w, "untrusted", http.StatusForbidden)
			return
		}
		limit := int64(MaxMessage)
		if strings.HasPrefix(r.URL.Path, "/v1/archive/push/") {
			limit = MaxPushMessage
		}
		if r.Method == http.MethodPost && r.URL.Path == "/v1/archive/push/messages" {
			_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(archivePushReadTimeout))
		}
		r.Body = http.MaxBytesReader(w, r.Body, limit)
		next.ServeHTTP(w, r.WithContext(WithPeerKey(r.Context(), key)))
	})
}

// handshakeFilter drops net/http's "TLS handshake error" lines: strangers
// probing the port are expected and not worth a log line each.
type handshakeFilter struct {
	w io.Writer
}

func (f handshakeFilter) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte("TLS handshake error")) {
		return len(p), nil
	}
	return f.w.Write(p)
}
