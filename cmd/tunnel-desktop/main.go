package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/maxzhang666/ops-tunnel/internal/api"
	"github.com/maxzhang666/ops-tunnel/internal/config"
	"github.com/maxzhang666/ops-tunnel/internal/engine"
	tunnelssh "github.com/maxzhang666/ops-tunnel/internal/ssh"
	"github.com/maxzhang666/ops-tunnel/internal/traffic"
	"github.com/maxzhang666/ops-tunnel/internal/tunnellog"
	"github.com/wailsapp/wails/v2"
	"github.com/wailsapp/wails/v2/pkg/options"
	"github.com/wailsapp/wails/v2/pkg/options/assetserver"
)

var version = "dev"

func main() {
	dataDir := flag.String("data-dir", "./data", "data directory")
	flag.Parse()

	logLevel := new(slog.LevelVar)
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: logLevel})))

	if err := os.MkdirAll(*dataDir, 0o755); err != nil {
		slog.Error("failed to create data dir", "err", err)
		os.Exit(1)
	}

	enc, encErr := config.InitEncryptor("desktop", *dataDir)
	if encErr != nil {
		slog.Warn("credential encryption unavailable", "err", encErr)
		enc = config.NopEncryptor{}
	}
	store := config.NewFileStore(filepath.Join(*dataDir, "config.json"), enc)

	ctx := context.Background()
	cfg, err := store.Load(ctx)
	if err != nil {
		slog.Error("failed to load config", "err", err)
		os.Exit(1)
	}
	if err := store.Save(ctx, cfg); err != nil {
		slog.Error("failed to save initial config", "err", err)
		os.Exit(1)
	}
	if level, ok := map[string]slog.Level{"debug": slog.LevelDebug, "info": slog.LevelInfo, "warn": slog.LevelWarn, "error": slog.LevelError}[cfg.General.LogLevel]; ok {
		logLevel.Set(level)
	}

	logs, logErr := tunnellog.NewRecorder(filepath.Join(*dataDir, "logs.db"), logLevel)
	if logErr != nil {
		slog.Error("tunnel log persistence unavailable", "err", logErr)
	}
	bus := engine.NewEventLogger(engine.NewEventBus(), logs)
	hostKeys, err := tunnelssh.NewJSONHostKeyStore(filepath.Join(*dataDir, "known_hosts.json"))
	if err != nil {
		slog.Error("failed to load known hosts", "err", err)
		os.Exit(1)
	}
	eng := engine.NewEngine(cfg, bus, hostKeys)

	trafficStore, err := traffic.NewStore(filepath.Join(*dataDir, "traffic.db"))
	if err != nil {
		slog.Error("failed to open traffic db", "err", err)
		os.Exit(1)
	}
	defer trafficStore.Close()
	trafficStore.Prune(30 * 24 * time.Hour)

	sampler := engine.NewTrafficSampler(eng, trafficStore)
	samplerCtx, samplerCancel := context.WithCancel(context.Background())
	defer samplerCancel()
	go sampler.Run(samplerCtx)

	// Find random available port for the API server
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		slog.Error("failed to find available port", "err", err)
		os.Exit(1)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()

	uiFS, err := frontendFS()
	if err != nil {
		slog.Error("failed to load frontend assets", "err", err)
		os.Exit(1)
	}

	srv := api.NewServer(api.ServerConfig{
		ListenAddr:  fmt.Sprintf("127.0.0.1:%d", port),
		UIEmbed:     uiFS,
		Version:     version,
		Mode:        "desktop",
		WsPort:      port,
		LogLevelVar: logLevel,
		Logs:        logs,
		Sampler:     sampler,
		TrafficDB:   trafficStore,
	}, store, cfg, eng, bus, hostKeys)

	go func() {
		if err := srv.Run(ctx); err != nil {
			slog.Error("server error", "err", err)
		}
	}()

	time.Sleep(100 * time.Millisecond)

	// Auto-start tunnels with policy.autoStart enabled
	for _, t := range cfg.Tunnels {
		if t.Policy.AutoStart {
			go eng.StartTunnel(context.Background(), t.ID)
		}
	}

	InitI18n(cfg)
	syncAutoStart(cfg, bus)
	app := NewApp(cfg, store, eng, bus)
	var shutdownOnce sync.Once
	shutdown := func() {
		shutdownOnce.Do(func() {
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := srv.Shutdown(shutCtx); err != nil {
				slog.Error("API shutdown error", "err", err)
			}
			if err := eng.Shutdown(shutCtx); err != nil {
				slog.Error("engine shutdown error", "err", err)
			}
			logCtx, logCancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer logCancel()
			if err := logs.Close(logCtx); err != nil {
				slog.Error("tunnel log shutdown error", "err", err)
			}
		})
	}
	defer shutdown()

	slog.Info("desktop starting", "api", fmt.Sprintf("http://localhost:%d", port))

	if err := wails.Run(&options.App{
		Title:         "OpsTunnel",
		Width:         1060,
		Height:        832,
		DisableResize: true,
		StartHidden:   false,
		Bind:          []interface{}{app},
		AssetServer: &assetserver.Options{
			Assets:  frontendAssets,
			Handler: srv.Handler(),
		},
		OnStartup:     app.Startup,
		OnBeforeClose: app.BeforeClose,
		OnShutdown: func(ctx context.Context) {
			if app.trayEnd != nil {
				app.trayEnd()
			}
			shutdown()
		},
	}); err != nil {
		slog.Error("wails error", "err", err)
		shutdown()
		os.Exit(1)
	}
}
