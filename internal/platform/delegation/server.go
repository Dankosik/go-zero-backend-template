package delegation

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
)

type Grant uint8

const (
	ServiceOnly Grant = iota + 1
	RequiresUser
)

type PeerPolicy struct {
	ClientID string
	Methods  map[string]Grant
}

type ServerConfig struct {
	Audience string
	Peers    map[string]PeerPolicy
}

// VerifiedCaller carries the authenticated mTLS peer DNS name and verified delegated access token
// attached by Server.UnaryServerInterceptor for RequiresUser methods.
type VerifiedCaller struct {
	Peer   string
	Access identity.Access
}

type callerKey struct{}

// Caller returns the verified delegating peer and user access token from ctx.
// It is populated only for gRPC methods configured with RequiresUser.
func Caller(ctx context.Context) (VerifiedCaller, bool) {
	c, ok := ctx.Value(callerKey{}).(VerifiedCaller)
	return c, ok && c.Peer != "" && c.Access.ClientID != "" && c.Access.Subject != ""
}

type frozenPeer struct {
	clientID string
	methods  map[string]Grant
}

// Server enforces per-peer mTLS authorization and delegated user token binding on gRPC methods.
type Server struct {
	trust        *identity.Trust
	audience     string
	allowedPeers []string
	peers        map[string]frozenPeer
}

// NewServer validates cfg and constructs a gRPC delegation Server.
func NewServer(trust *identity.Trust, cfg ServerConfig) (*Server, error) {
	if len(cfg.Peers) == 0 {
		return nil, fmt.Errorf("delegation server requires at least one peer policy: %w", identity.ErrConfig)
	}
	peers := make(map[string]frozenPeer, len(cfg.Peers))
	seenClients := make(map[string]struct{})
	needsTrust := false
	for peerDNS, policy := range cfg.Peers {
		if !endpoint.DNSName(peerDNS) {
			return nil, fmt.Errorf("delegation peer %q must be an explicit DNS name: %w", peerDNS, identity.ErrConfig)
		}
		if len(policy.Methods) == 0 {
			return nil, fmt.Errorf("delegation peer %q requires at least one method grant: %w", peerDNS, identity.ErrConfig)
		}
		methods := make(map[string]Grant, len(policy.Methods))
		peerNeedsUser := false
		for method, grant := range policy.Methods {
			if !peer.ValidFullMethod(method) {
				return nil, fmt.Errorf("delegation peer %q method %q must be a canonical gRPC full method name: %w", peerDNS, method, identity.ErrConfig)
			}
			if grant != ServiceOnly && grant != RequiresUser {
				return nil, fmt.Errorf("delegation peer %q method %q grant must be ServiceOnly or RequiresUser: %w", peerDNS, method, identity.ErrConfig)
			}
			if grant == RequiresUser {
				peerNeedsUser = true
				needsTrust = true
			}
			methods[method] = grant
		}
		if peerNeedsUser {
			if err := (identity.DelegatedProfile{DelegatorClientID: policy.ClientID, Audience: cfg.Audience}).Validate(); err != nil {
				return nil, fmt.Errorf("delegation peer %q: %w", peerDNS, err)
			}
			if _, exists := seenClients[policy.ClientID]; exists {
				return nil, fmt.Errorf("delegation peer %q client ID %q duplicates another peer: %w", peerDNS, policy.ClientID, identity.ErrConfig)
			}
			seenClients[policy.ClientID] = struct{}{}
		} else if policy.ClientID != "" {
			return nil, fmt.Errorf("service-only delegation peer %q must not configure a client ID: %w", peerDNS, identity.ErrConfig)
		}
		peers[peerDNS] = frozenPeer{clientID: policy.ClientID, methods: methods}
	}
	if needsTrust && (trust == nil || trust.Issuer() == "") {
		return nil, fmt.Errorf("delegation server with RequiresUser methods requires an initialized trust source: %w", identity.ErrConfig)
	}
	allowedPeers := slices.Sorted(maps.Keys(peers))
	return &Server{
		trust:        trust,
		audience:     cfg.Audience,
		allowedPeers: allowedPeers,
		peers:        peers,
	}, nil
}

func (s *Server) AllowedPeers() []string {
	if s == nil {
		return nil
	}
	return slices.Clone(s.allowedPeers)
}

func (s *Server) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
		peerDNS, ok := peer.Identity(ctx)
		var policy frozenPeer
		if s != nil && ok {
			policy = s.peers[peerDNS]
		}
		grant := policy.methods[info.FullMethod]
		if grant != ServiceOnly && grant != RequiresUser {
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		md, _ := metadata.FromIncomingContext(ctx)
		if !peer.AllowedMetadata(md, grant == RequiresUser) {
			return nil, status.Error(codes.Unauthenticated, "unauthorized")
		}
		if grant == ServiceOnly {
			return handle(ctx, req)
		}
		raw, bearerStatus := identity.ParseBearer(md.Get("authorization"))
		if bearerStatus == identity.BearerMissing {
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		if bearerStatus != identity.BearerValid {
			return nil, status.Error(codes.Unauthenticated, "unauthorized")
		}
		access, err := s.trust.DelegatedAccess(ctx, raw, identity.DelegatedProfile{
			DelegatorClientID: policy.clientID,
			Audience:          s.audience,
		})
		if err != nil {
			switch {
			case ctx.Err() != nil && errors.Is(err, context.Canceled):
				return nil, status.Error(codes.Canceled, "canceled")
			case errors.Is(err, context.DeadlineExceeded):
				identity.RecordAuthSourceError(ctx, identity.AuthSourceTimeout)
				slog.WarnContext(ctx, "delegated authentication", slog.String("outcome", string(identity.AuthSourceTimeout)))
				peer.MarkUncommitted(ctx)
				return nil, status.Error(codes.DeadlineExceeded, "deadline exceeded")
			case errors.Is(err, identity.ErrUnavailable):
				identity.RecordAuthSourceError(ctx, identity.AuthSourceUnavailable)
				slog.WarnContext(ctx, "delegated authentication", slog.String("outcome", string(identity.AuthSourceUnavailable)))
				peer.MarkUncommitted(ctx)
				return nil, status.Error(codes.Unavailable, "unavailable")
			default:
				return nil, status.Error(codes.Unauthenticated, "unauthorized")
			}
		}
		verified := VerifiedCaller{
			Peer:   peerDNS,
			Access: access,
		}
		return handle(context.WithValue(ctx, callerKey{}, verified), req)
	}
}
