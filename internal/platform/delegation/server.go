package delegation

import (
	"context"
	"errors"
	"slices"
	"strings"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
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

type VerifiedCaller struct {
	Peer      string
	Delegator string
	ClientID  string
	Access    identity.Access
}

type callerKey struct{}

func Caller(ctx context.Context) (VerifiedCaller, bool) {
	c, ok := ctx.Value(callerKey{}).(VerifiedCaller)
	return c, ok && c.Peer != "" && c.Delegator != "" && c.ClientID != "" && c.Access.Subject != ""
}

type frozenPeer struct {
	clientID string
	methods  map[string]Grant
}

type Server struct {
	trust        *identity.Trust
	audience     string
	allowedPeers []string
	peers        map[string]frozenPeer
	clientToPeer map[string]string
}

func NewServer(trust *identity.Trust, cfg ServerConfig) (*Server, error) {
	if len(cfg.Peers) == 0 {
		return nil, errors.New("delegation server requires at least one peer policy")
	}
	allowedPeers := make([]string, 0, len(cfg.Peers))
	peers := make(map[string]frozenPeer, len(cfg.Peers))
	clientToPeer := make(map[string]string)
	needsTrust := false
	for peerDNS, policy := range cfg.Peers {
		if !endpoint.DNSName(peerDNS) {
			return nil, errors.New("delegation server requires explicit peer DNS names")
		}
		if len(policy.Methods) == 0 {
			return nil, errors.New("delegation peer policy requires at least one method grant")
		}
		methods := make(map[string]Grant, len(policy.Methods))
		peerNeedsUser := false
		for method, grant := range policy.Methods {
			if !strings.HasPrefix(method, "/") || strings.TrimSpace(method) != method {
				return nil, errors.New("delegation method must be a canonical gRPC full method name")
			}
			if grant != ServiceOnly && grant != RequiresUser {
				return nil, errors.New("delegation method grant must be ServiceOnly or RequiresUser")
			}
			if grant == RequiresUser {
				peerNeedsUser = true
				needsTrust = true
			}
			methods[method] = grant
		}
		if peerNeedsUser {
			if err := (identity.DelegatedProfile{DelegatorClientID: policy.ClientID, Audience: cfg.Audience}).Validate(); err != nil {
				return nil, err
			}
			if _, exists := clientToPeer[policy.ClientID]; exists {
				return nil, errors.New("delegation client IDs must map uniquely to peer DNS names")
			}
			clientToPeer[policy.ClientID] = peerDNS
		} else if policy.ClientID != "" {
			return nil, errors.New("service-only peer policy must not configure a delegation client ID")
		}
		allowedPeers = append(allowedPeers, peerDNS)
		peers[peerDNS] = frozenPeer{clientID: policy.ClientID, methods: methods}
	}
	if needsTrust && (trust == nil || trust.Issuer() == "") {
		return nil, errors.New("delegation server with RequiresUser methods requires an initialized trust source")
	}
	slices.Sort(allowedPeers)
	return &Server{
		trust:        trust,
		audience:     cfg.Audience,
		allowedPeers: allowedPeers,
		peers:        peers,
		clientToPeer: clientToPeer,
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
		if s == nil || len(s.peers) == 0 {
			peer.ObserveAccess(ctx, "service", "peer_denied")
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		peerDNS, ok := peer.Identity(ctx)
		if !ok {
			peer.ObserveAccess(ctx, "service", "peer_denied")
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		policy, ok := s.peers[peerDNS]
		if !ok {
			peer.ObserveAccess(ctx, "service", "peer_denied")
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		grant := policy.methods[info.FullMethod]
		if grant != ServiceOnly && grant != RequiresUser {
			peer.ObserveAccess(ctx, "service", "peer_denied")
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		md, _ := metadata.FromIncomingContext(ctx)
		for key := range md {
			switch key {
			case ":authority", "content-type", "user-agent", "grpc-accept-encoding", "traceparent", "tracestate":
			case "authorization":
				if grant != RequiresUser {
					peer.ObserveAccess(ctx, "service", "delegation_denied")
					return nil, status.Error(codes.Unauthenticated, "unauthorized")
				}
			default:
				peer.ObserveAccess(ctx, "service", "delegation_denied")
				return nil, status.Error(codes.Unauthenticated, "unauthorized")
			}
		}
		if grant == ServiceOnly {
			peer.ObserveAccess(ctx, "service", "allowed")
			return handle(ctx, req)
		}
		raw, present, valid := bearerMetadata(md)
		if !present {
			peer.ObserveAccess(ctx, "service", "caller_kind_denied")
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		if !valid || s.trust == nil || policy.clientID == "" {
			peer.ObserveAccess(ctx, "service", "delegation_denied")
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
				peer.ObserveAccess(ctx, "delegated", "source_timeout")
				MarkUncommitted(ctx)
				return nil, status.Error(codes.DeadlineExceeded, "deadline exceeded")
			case errors.Is(err, identity.ErrUnavailable):
				peer.ObserveAccess(ctx, "delegated", "source_unavailable")
				MarkUncommitted(ctx)
				return nil, status.Error(codes.Unavailable, "unavailable")
			default:
				peer.ObserveAccess(ctx, "service", "delegation_denied")
				return nil, status.Error(codes.Unauthenticated, "unauthorized")
			}
		}
		delegatorPeer, ok := s.clientToPeer[access.ClientID]
		if !ok || delegatorPeer != peerDNS {
			peer.ObserveAccess(ctx, "service", "delegation_denied")
			return nil, status.Error(codes.Unauthenticated, "unauthorized")
		}
		verified := VerifiedCaller{
			Peer:      peerDNS,
			Delegator: delegatorPeer,
			ClientID:  access.ClientID,
			Access:    access,
		}
		peer.ObserveAccess(ctx, "delegated", "allowed")
		return handle(context.WithValue(ctx, callerKey{}, verified), req)
	}
}

func bearerMetadata(md metadata.MD) (raw string, present bool, valid bool) {
	values := md.Get("authorization")
	if len(values) == 0 {
		return "", false, false
	}
	if len(values) != 1 || strings.Contains(values[0], ",") {
		return "", true, false
	}
	scheme, token, _ := strings.Cut(values[0], " ")
	token = strings.TrimLeft(token, " ")
	if !strings.EqualFold(scheme, "Bearer") || token == "" || strings.ContainsAny(token, " \t") {
		return "", true, false
	}
	return token, true, true
}
