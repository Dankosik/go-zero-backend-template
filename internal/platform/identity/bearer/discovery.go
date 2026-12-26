package identity

import (
	"context"

	"github.com/coreos/go-oidc/v3/oidc"
)

// Endpoints holds the HTTPS OIDC/OAuth2 endpoints. A successful Trust.Endpoints
// call always provides JWKSURL. The other URLs depend on discovery mode and
// issuer metadata. Callers must check that the URLs they need are present.
type Endpoints struct {
	AuthURL         string
	TokenURL        string
	JWKSURL         string
	EndSessionURL   string
	AuthResponseISS bool
}

// Endpoints returns configured or discovered OIDC/OAuth2 endpoints. When
// discovery is enabled, callers share the in-flight lookup. Canceling a caller's
// wait leaves the lookup running. A success is cached and a later call can
// retry a failure.
func (t *Trust) Endpoints(ctx context.Context) (Endpoints, error) {
	if t == nil || t.ctx == nil {
		return Endpoints{}, ErrUnavailable
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ctx.Err() != nil {
		return Endpoints{}, ErrUnavailable
	}
	if t.endpoints != nil {
		return *t.endpoints, nil
	}
	if err := ctx.Err(); err != nil {
		return Endpoints{}, err
	}
	if t.discoverPending == nil {
		t.discoverPending = make(chan struct{})
		go t.runDiscovery(context.WithoutCancel(ctx))
	}
	pending := t.discoverPending
	t.mu.Unlock()
	select {
	case <-ctx.Done():
	case <-pending:
	}
	t.mu.Lock()
	if t.ctx.Err() != nil {
		return Endpoints{}, ErrUnavailable
	}
	if err := ctx.Err(); err != nil {
		return Endpoints{}, err
	}
	if t.endpoints != nil {
		return *t.endpoints, nil
	}
	return Endpoints{}, t.discoverErr
}

func (t *Trust) runDiscovery(ctx context.Context) {
	ep, err := t.fetchDiscovery(ctx)
	t.mu.Lock()
	defer t.mu.Unlock()
	if err == nil {
		t.endpoints = &ep
		t.discoverErr = nil
	} else {
		t.discoverErr = ErrUnavailable
	}
	close(t.discoverPending)
	t.discoverPending = nil
}

func (t *Trust) fetchDiscovery(ctx context.Context) (Endpoints, error) {
	provider, err := oidc.NewProvider(oidc.ClientContext(ctx, t.boundedClient()), t.cfg.Issuer)
	if err != nil {
		return Endpoints{}, ErrUnavailable
	}
	var meta struct {
		JWKSURL         string `json:"jwks_uri"`
		EndSessionURL   string `json:"end_session_endpoint"`
		RevocationURL   string `json:"revocation_endpoint"`
		AuthResponseISS bool   `json:"authorization_response_iss_parameter_supported"`
	}
	if err := provider.Claims(&meta); err != nil {
		return Endpoints{}, ErrUnavailable
	}
	ep := provider.Endpoint()
	endpoints := Endpoints{
		AuthURL:         ep.AuthURL,
		TokenURL:        ep.TokenURL,
		JWKSURL:         meta.JWKSURL,
		EndSessionURL:   meta.EndSessionURL,
		AuthResponseISS: meta.AuthResponseISS,
	}
	if !validHTTPSURL(endpoints.JWKSURL) {
		return Endpoints{}, ErrUnavailable
	}
	for _, optional := range []string{endpoints.AuthURL, endpoints.TokenURL, endpoints.EndSessionURL, meta.RevocationURL} {
		if optional != "" && !validHTTPSURL(optional) {
			return Endpoints{}, ErrUnavailable
		}
	}
	return endpoints, nil
}
