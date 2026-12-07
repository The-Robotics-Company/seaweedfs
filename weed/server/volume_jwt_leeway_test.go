package weed_server

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	jwt "github.com/golang-jwt/jwt/v5"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/spf13/viper"
)

// A signer whose clock is behind the volume server mints tokens that the
// volume server sees as already expired. Within clock_leeway_seconds they
// must still verify, for reads and writes alike.
func TestVolumeJwtAllowsClockLeeway(t *testing.T) {
	const fid = "3,01637037d6"
	mint := func(key string, expiredFor time.Duration) *http.Request {
		claims := security.SeaweedFileIdClaims{Fid: fid, RegisteredClaims: jwt.RegisteredClaims{ExpiresAt: jwt.NewNumericDate(time.Now().Add(-expiredFor))}}
		token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(key))
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest(http.MethodGet, "/"+fid, nil)
		r.Header.Set("Authorization", "Bearer "+token)
		return r
	}
	vs := &VolumeServer{guard: security.NewGuard(nil, "volume-write", 10, "volume-read", 10, "", "")}
	check := func(expiredFor time.Duration, want bool) {
		t.Helper()
		for _, tc := range []struct {
			key     string
			isWrite bool
		}{{"volume-write", true}, {"volume-read", false}} {
			if got := vs.maybeCheckJwtAuthorization(mint(tc.key, expiredFor), "3", "01637037d6", tc.isWrite); got != want {
				t.Errorf("write=%v, token expired %v ago, leeway %v: authorized=%v, want %v", tc.isWrite, expiredFor, time.Duration(vs.jwtClockLeeway.Load()), got, want)
			}
		}
	}

	v := util.NewViperProxy(viper.New())
	vs.loadJwtClockLeeway(v)
	check(20*time.Second, true)
	check(40*time.Second, false)

	v.Set("jwt.signing.clock_leeway_seconds", 120)
	vs.loadJwtClockLeeway(v)
	check(100*time.Second, true)

	v.Set("jwt.signing.clock_leeway_seconds", -1)
	vs.loadJwtClockLeeway(v)
	check(2*time.Second, false)
}
