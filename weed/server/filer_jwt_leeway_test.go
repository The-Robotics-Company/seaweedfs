package weed_server

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/seaweedfs/seaweedfs/weed/security"
)

// A filer whose clock runs ahead of the mount that minted a short-lived read
// token must still accept it within jwt.filer_signing.clock_leeway_seconds.
func TestFilerHttpJwtAllowsClockLeeway(t *testing.T) {
	fs := &FilerServer{
		filerGuard: security.NewGuard(nil, tusTestWriteKey, 0, tusTestReadKey, 0, "", ""),
		option:     &FilerOption{},
	}
	fs.grpcScopeSettings.Store(&grpcScopeSettings{leeway: 30 * time.Second})
	token := func(expiredAgo time.Duration) string {
		claims := security.SeaweedFilerClaims{RegisteredClaims: jwt.RegisteredClaims{ExpiresAt: jwt.NewNumericDate(time.Now().Add(-expiredAgo))}}
		s, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(tusTestReadKey))
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	for _, tt := range []struct {
		name       string
		expiredAgo time.Duration
		want       bool
	}{
		{"expired within leeway", 20 * time.Second, true},
		{"expired beyond leeway", 5 * time.Minute, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/?proxyChunkId=3,01637037d6", nil)
			r.Header.Set("Authorization", "Bearer "+token(tt.expiredAgo))
			if _, got := fs.authenticateFilerJwt(r, false); got != tt.want {
				t.Fatalf("authenticated = %v, want %v", got, tt.want)
			}
		})
	}
}
