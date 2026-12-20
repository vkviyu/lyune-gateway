//go:build natsintegration

package natsbackend_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
)

// The zero value runs the same suite with mTLS alone.
type credentials struct {
	config, gateway, reactor string
}

// Issue short-lived credentials for this test only. The operator and account
// keys never leave memory. The two users have opposite subject permissions.
func issueCredentials(t *testing.T) credentials {
	t.Helper()
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		file := filepath.Join(dir, name)
		check(t, os.WriteFile(file, data, 0600))
		return file
	}
	expires := time.Now().Add(10 * time.Minute).Unix()
	op, err := nkeys.CreateOperator()
	check(t, err)
	defer op.Wipe()
	opID, err := op.PublicKey()
	check(t, err)
	operator := jwt.NewOperatorClaims(opID)
	operator.Name, operator.Expires = "test", expires
	opJWT, err := operator.Encode(op)
	check(t, err)

	account, err := nkeys.CreateAccount()
	check(t, err)
	defer account.Wipe()
	accountID, err := account.PublicKey()
	check(t, err)
	claims := jwt.NewAccountClaims(accountID)
	claims.Name, claims.Expires = "relay", expires
	accountJWT, err := claims.Encode(op)
	check(t, err)

	user := func(name string, publish, subscribe jwt.StringList) string {
		key, err := nkeys.CreateUser()
		check(t, err)
		defer key.Wipe()
		id, err := key.PublicKey()
		check(t, err)
		u := jwt.NewUserClaims(id)
		u.Name, u.Expires = name, expires
		u.Pub.Allow, u.Sub.Allow = publish, subscribe
		token, err := u.Encode(account)
		check(t, err)
		seed, err := key.Seed()
		check(t, err)
		defer clear(seed)
		data, err := jwt.FormatUserConfig(token, seed)
		check(t, err)
		defer clear(data)
		return write(name+".creds", data)
	}
	var routes jwt.StringList
	for _, realm := range []int{7, 8} {
		routes = append(routes, fmt.Sprintf("%s.req.%d.1.%d", prefix, realm, realm))
		for _, key := range []int{0, 1, 3} {
			routes = append(routes, fmt.Sprintf("%s.req.%d.2.%d", prefix, realm, key))
		}
	}
	config := fmt.Appendf(nil, "operator: %q\nresolver: MEMORY\nresolver_preload: { %s: %q }\n",
		write("operator.jwt", []byte(opJWT)), accountID, accountJWT)
	outbound := append(routes, prefix+".in.*.*")
	return credentials{
		config:  write("broker.conf", config),
		gateway: user("gateway", outbound, jwt.StringList{prefix + ".gw.*.>"}),
		reactor: user("reactor", jwt.StringList{prefix + ".gw.>"}, outbound),
	}
}

// A valid client certificate alone must not authorize a NATS user. The
// gateway can publish to, but cannot consume, the service request subjects.
func (c credentials) checkPermissions(t *testing.T, url string) {
	t.Helper()
	if nc, err := nats.Connect(url, tlsOptions()...); err == nil {
		nc.Close()
		t.Fatal("broker accepted a missing user credential")
	} else if !errors.Is(err, nats.ErrAuthorization) {
		t.Fatalf("expected authorization failure, got %v", err)
	}
	violation := make(chan error, 1)
	opts := append(tlsOptions(), nats.UserCredentials(c.gateway),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			select {
			case violation <- err:
			default:
			}
		}))
	nc, err := nats.Connect(url, opts...)
	check(t, err)
	defer nc.Close()
	_, err = nc.SubscribeSync(prefix + ".req.7.2.0")
	check(t, err)
	check(t, nc.FlushTimeout(time.Second))
	if err := await(t, violation); !errors.Is(err, nats.ErrPermissionViolation) {
		t.Fatalf("expected subscription permission failure, got %v", err)
	}
}
