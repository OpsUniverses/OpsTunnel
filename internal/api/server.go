package api

import (
	"context"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/maxzhang666/ops-tunnel/internal/config"
	"github.com/maxzhang666/ops-tunnel/internal/engine"
	tunnelssh "github.com/maxzhang666/ops-tunnel/internal/ssh"
	"github.com/maxzhang666/ops-tunnel/internal/traffic"
	"github.com/maxzhang666/ops-tunnel/internal/tunnellog"
)

// ServerConfig holds HTTP server settings.
type ServerConfig struct {
	ListenAddr  string
	UIDir       string
	UIEmbed     fs.FS
	Token       string
	Version     string
	Mode        string
	WsPort      int // actual API port for WebSocket (desktop mode)
	LogLevelVar *slog.LevelVar
	Sampler     TrafficSamplerAPI
	TrafficDB   TrafficQueryAPI
	Logs        TunnelLogAPI
	WebAuth     *config.WebAuth // nil = auth not enabled
	Sessions    *SessionStore   // nil = use in-memory store (default)
}

// TrafficSamplerAPI provides realtime traffic samples.
type TrafficSamplerAPI interface {
	GetRealtime() []TrafficSampleDTO
}

// TrafficSampleDTO is a traffic data point.
type TrafficSampleDTO = engine.TrafficSample

// TrafficQueryAPI provides historical traffic queries.
type TrafficQueryAPI interface {
	Query(from, to time.Time, step time.Duration) ([]traffic.Sample, error)
}

// TunnelLogAPI provides persisted tunnel history and persistence health.
type TunnelLogAPI interface {
	Query(context.Context, string, tunnellog.Query) (tunnellog.Page, error)
	Status() tunnellog.Status
}

// Server is the HTTP API server.
type Server struct {
	cfg      ServerConfig
	store    config.Store
	eng      engine.Engine
	bus      engine.EventBus
	hostKeys tunnelssh.HostKeyStore
	mu       sync.RWMutex
	data     *config.Config
	router   chi.Router
	http     *http.Server
	sessions *SessionStore
	webAuth  *webAuthConfig
	tickets  wsTicketStore

	requestMu sync.Mutex
	closing   bool
	requests  map[*activeRequest]struct{}
	drained   chan struct{}
}

// NewServer creates an API server with the given config store.
func NewServer(cfg ServerConfig, store config.Store, data *config.Config, eng engine.Engine, bus engine.EventBus, hostKeys tunnelssh.HostKeyStore) *Server {
	r := chi.NewRouter()

	sessions := cfg.Sessions
	if sessions == nil {
		sessions = NewSessionStore()
	}

	s := &Server{
		cfg:      cfg,
		store:    store,
		eng:      eng,
		bus:      bus,
		hostKeys: hostKeys,
		data:     data,
		router:   r,
		sessions: sessions,
		requests: make(map[*activeRequest]struct{}),
		drained:  make(chan struct{}),
	}

	if cfg.WebAuth != nil {
		s.webAuth = &webAuthConfig{
			Username:     cfg.WebAuth.Username,
			PasswordHash: cfg.WebAuth.PasswordHash,
		}
	}

	r.Use(SecurityHeaders)
	r.Use(s.trackRequests)
	r.Use(requestLogger)
	r.Use(middleware.Recoverer)
	r.Use(CORS)

	s.registerRoutes()
	return s
}

// saveConfig validates and persists the current in-memory config.
// Caller must hold s.mu write lock.
func (s *Server) saveConfig(ctx context.Context) (*config.ValidationResult, error) {
	vr := config.ValidateConfig(s.data)
	if vr.HasErrors() {
		return vr, nil
	}
	if err := s.store.Save(ctx, s.data); err != nil {
		return nil, err
	}
	return vr, nil
}

// Handler returns the HTTP handler for use by external servers (e.g., Wails AssetServer).
func (s *Server) Handler() http.Handler {
	return s.router
}

func (s *Server) Run(ctx context.Context) error {
	server := &http.Server{
		Addr:    s.cfg.ListenAddr,
		Handler: s.router,
		BaseContext: func(_ net.Listener) context.Context {
			return ctx
		},
	}
	s.requestMu.Lock()
	if s.closing {
		s.requestMu.Unlock()
		return nil
	}
	s.http = server
	s.requestMu.Unlock()

	slog.Info("server starting", "addr", s.cfg.ListenAddr)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

// StartSessionCleanup starts periodic session cleanup.
func (s *Server) StartSessionCleanup(interval time.Duration, done <-chan struct{}) {
	s.sessions.StartCleanup(interval, done)
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.requestMu.Lock()
	if s.drained == nil {
		s.drained = make(chan struct{})
	}
	var cancels []context.CancelFunc
	if !s.closing {
		s.closing = true
		cancels = make([]context.CancelFunc, 0, len(s.requests))
		for request := range s.requests {
			cancels = append(cancels, request.cancel)
		}
		if len(s.requests) == 0 {
			close(s.drained)
		}
	}
	drained, server := s.drained, s.http
	s.requestMu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	if server != nil {
		if err := server.Shutdown(ctx); err != nil {
			return err
		}
	}
	select {
	case <-drained:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
