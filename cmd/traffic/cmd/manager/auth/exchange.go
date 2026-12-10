package auth

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const exchangePrefix = "tpd1."

type exchangeVerifier struct {
	issuer, audience string
	keys             map[string]ed25519.PublicKey
}

// ConfigureClientExchange enables locally verified client credentials only on
// the internal listener. Partial configuration fails startup.
func (i *Interceptor) ConfigureClientExchange() error {
	issuer := os.Getenv("TELEPRESENCE_TOKEN_EXCHANGE_ISSUER")
	audience := os.Getenv("TELEPRESENCE_TOKEN_EXCHANGE_AUDIENCE")
	raw := os.Getenv("TELEPRESENCE_TOKEN_EXCHANGE_KEYS")
	if issuer == "" && audience == "" && raw == "" {
		return nil
	}
	var keys map[string]string
	if i.mode == ModeDisabled || issuer == "" || audience == "" || json.Unmarshal([]byte(raw), &keys) != nil || len(keys) == 0 {
		return errors.New("client exchange requires authentication, issuer, audience and public keys")
	}
	verifier := &exchangeVerifier{issuer: issuer, audience: audience, keys: make(map[string]ed25519.PublicKey, len(keys))}
	for id, encoded := range keys {
		key, err := base64.StdEncoding.Strict().DecodeString(encoded)
		if id == "" || err != nil || len(key) != ed25519.PublicKeySize {
			return errors.New("invalid client exchange public key")
		}
		verifier.keys[id] = key
	}
	i.exchange = verifier
	return nil
}

type exchangeClaims struct {
	Issuer   string   `json:"iss"`
	Audience string   `json:"aud"`
	Subject  string   `json:"sub"`
	UID      string   `json:"uid"`
	Groups   []string `json:"groups"`
	Issued   int64    `json:"iat"`
	Expires  int64    `json:"exp"`
}

func (v *exchangeVerifier) verify(raw string, now int64) *Principal {
	if v == nil || len(raw) > 128<<10 || !strings.HasPrefix(raw, exchangePrefix) || strings.ContainsAny(raw, "\r\n") {
		return nil
	}
	headerPart, rest, ok := strings.Cut(strings.TrimPrefix(raw, exchangePrefix), ".")
	if !ok || len(headerPart) > 1024 {
		return nil
	}
	payload, signature, ok := strings.Cut(rest, ".")
	if !ok {
		return nil
	}
	var header struct {
		Algorithm string `json:"alg"`
		Type      string `json:"typ"`
		KeyID     string `json:"kid"`
	}
	enc := base64.RawURLEncoding.Strict()
	h, err := enc.DecodeString(headerPart)
	if err != nil || json.Unmarshal(h, &header, json.RejectUnknownMembers(true)) != nil || header.Algorithm != "EdDSA" || header.Type != "JWT" {
		return nil
	}
	key := v.keys[header.KeyID]
	decoded, err := enc.DecodeString(signature)
	if err != nil || key == nil || !ed25519.Verify(key, []byte(headerPart+"."+payload), decoded) {
		return nil
	}
	body, err := enc.DecodeString(payload)
	var c exchangeClaims
	if err != nil || json.Unmarshal(body, &c, json.RejectUnknownMembers(true)) != nil || c.Issuer != v.issuer || c.Audience != v.audience {
		return nil
	}
	if c.Issued <= 0 || c.Issued > now || c.Expires <= now || c.Expires-c.Issued > 300 {
		return nil
	}
	return c.principal()
}

func (c *exchangeClaims) principal() *Principal {
	identity, ok := strings.CutPrefix(c.Subject, "aad:sp:")
	tenant, uid, found := strings.Cut(identity, ":")
	if !ok || !found || uid != c.UID || !canonicalUUID(tenant) || !canonicalUUID(uid) || c.Groups == nil {
		return nil
	}
	for _, g := range c.Groups {
		if g == "" || strings.TrimSpace(g) != g || strings.ContainsAny(g, "\x00\r\n") || strings.HasPrefix(g, "system:") && g != "system:authenticated" {
			return nil
		}
	}
	// No pod binding or ManagerAudience: shared RPCs still require the
	// original agent credential for any operation on an agent session.
	return &Principal{Username: c.Subject, UID: c.UID, Groups: c.Groups, exchanged: true}
}

func canonicalUUID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil && id.String() == s
}

func (i *Interceptor) authenticateExchange(ctx context.Context, method, token string) (context.Context, error) {
	const prefix = "/telepresence.manager.Manager/"
	if i.mode != ModeDisabled && exchangeClientMethod(strings.TrimPrefix(method, prefix)) && strings.HasPrefix(method, prefix) {
		if p := i.exchange.verify(token, time.Now().Unix()); p != nil {
			return WithPrincipal(ctx, p), nil
		}
	}
	return ctx, status.Error(codes.Unauthenticated, "invalid client exchange credential")
}

// Explicit allowlist: new agent and observer methods do not inherit client trust.
func exchangeClientMethod(method string) bool {
	switch method {
	case "Version", "GetAgentImageFQN", "GetAgentConfig", "GetClientConfig", "GetTelepresenceAPI", "ArriveAsClient", "ReconnectClient", "Remain", "Depart",
		"SetLogLevel", "StreamLogs", "WatchAgentPods", "WatchAgentPodsDelta", "WatchAgentPodsInNamespacesDelta", "WatchAgents", "WatchAgentsDelta",
		"WatchIntercepts", "WatchInterceptsDelta", "WatchSessionEvents", "WatchWorkloads", "WatchClusterInfo", "WatchNamespaces", "EnsureAgent",
		"ReleaseAgent", "PrepareIntercept", "CreateIntercept", "RemoveIntercept", "GetIntercept", "GetKnownWorkloadKinds", "Lookup", "LookupDNS",
		"ResolveServicePort", "Tunnel", "GetQuicTunnelEndpoint", "GetSessionCredential", "ReportMetrics", "UninstallAgents":
		return true
	}
	return false
}
