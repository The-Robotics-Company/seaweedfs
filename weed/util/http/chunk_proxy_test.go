package http

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestIsProxyChunkUrl(t *testing.T) {
	for _, tc := range []struct {
		urlString string
		want      bool
	}{
		{ProxyChunkUrl("filer:8888", "3,01637037d6"), true},
		{"http://filer:8888/?proxyChunkId=3,01637037d6&readDeleted=true", true},
		{"http://volume:8080/3,01637037d6", false},
		{"http://volume:8080/3,01637037d6?readDeleted=true", false},
		{"", false},
	} {
		if got := IsProxyChunkUrl(tc.urlString); got != tc.want {
			t.Errorf("IsProxyChunkUrl(%q) = %v, want %v", tc.urlString, got, tc.want)
		}
	}
}

// The credential a proxied chunk carries is a filer one, signed with the key
// for the access level the caller is about to use.
func TestJwtForFilerServer(t *testing.T) {
	const (
		writeKey = "filer-write-key"
		readKey  = "filer-read-key"
	)
	v := util.GetViper()
	v.Set("jwt.filer_signing.key", writeKey)
	v.Set("jwt.filer_signing.read.key", readKey)

	for _, tc := range []struct {
		name     string
		isWrite  bool
		signedBy string
		otherKey string
	}{
		{"read", false, readKey, writeKey},
		{"write", true, writeKey, readKey},
	} {
		t.Run(tc.name, func(t *testing.T) {
			token := security.EncodedJwt(JwtForFilerServer(tc.isWrite))
			claims := &security.SeaweedFilerClaims{}
			if _, err := security.DecodeJwt(security.SigningKey(tc.signedBy), token, claims); err != nil {
				t.Fatalf("token does not validate against the %s key: %v", tc.name, err)
			}
			if claims.ExpiresAt == nil {
				t.Fatal("token never expires")
			}
			if _, err := security.DecodeJwt(security.SigningKey(tc.otherKey), token, &security.SeaweedFilerClaims{}); err == nil {
				t.Fatal("token also validates against the other access level's key")
			}
		})
	}
}

func TestJwtForFilerServerWithoutKeys(t *testing.T) {
	loadFilerJwtConfigOnce.Do(func() {})
	write, read := filerSigningKey, filerReadSigningKey
	t.Cleanup(func() { filerSigningKey, filerReadSigningKey = write, read })
	filerSigningKey, filerReadSigningKey = nil, nil

	for _, isWrite := range []bool{false, true} {
		if token := JwtForFilerServer(isWrite); token != "" {
			t.Errorf("unconfigured signing key still produced %q", token)
		}
	}
}

// A filer proxying a read can stall past the read token's life (qual-tier: a
// volume server cut from its bucket); the retry must carry a fresh filer token,
// since the filer refuses an expired one as non-retryable.
func TestRetriedProxyReadMintsAFreshFilerToken(t *testing.T) {
	loadFilerJwtConfigOnce.Do(func() {})
	key, expires := filerReadSigningKey, filerReadSigningKeyExpires
	t.Cleanup(func() { filerReadSigningKey, filerReadSigningKeyExpires = key, expires })
	filerReadSigningKey, filerReadSigningKeyExpires = security.SigningKey("read-key"), 1

	payload := []byte("chunk contents")
	var calls atomic.Int32
	filer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := security.DecodeJwt(filerReadSigningKey, security.GetJwt(r), &security.SeaweedFilerClaims{}); err != nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if calls.Add(1) == 1 {
			time.Sleep(2100 * time.Millisecond) // the stalled volume server, past the token's second
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.Write(payload)
	}))
	defer filer.Close()

	for _, full := range []bool{true, false} {
		calls.Store(0)
		buffer := make([]byte, len(payload))
		n, err := RetriedFetchChunkData(context.Background(), buffer, []string{ProxyChunkUrl(strings.TrimPrefix(filer.URL, "http://"), "3,abc")}, nil, false, full, 0, "3,abc", nil)
		if err != nil {
			t.Fatalf("full chunk %v: read after a stalled proxy: %v", full, err)
		}
		if string(buffer[:n]) != string(payload) {
			t.Fatalf("full chunk %v: got %q, want %q", full, buffer[:n], payload)
		}
	}
}
