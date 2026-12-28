package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"s3-stream-gateway/internal/gateway"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lshortfile)

	roleFlag := flag.String("role", "", "node role: all | api | worker (overrides GATEWAY_ROLE)")
	flag.Parse()

	cfg, err := gateway.LoadConfig(*roleFlag)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	store, err := gateway.OpenStore(cfg)
	if err != nil {
		log.Fatalf("open store (%s): %v", cfg.RedactedDatabaseURL(), err)
	}
	defer store.Close()

	tokens, err := gateway.NewTokenCodecFromKeyRing(cfg.TokenKeyRing, cfg.TokenSignVersion)
	if err != nil {
		log.Fatalf("init token codec: %v", err)
	}

	s3f := gateway.NewS3Factory(cfg)
	tc := gateway.NewTranscoder(cfg, s3f, store, tokens)

	log.Printf("[gateway] starting v3.2 role=%s node=%s keys=%d token_sign=%s db=%s (%s) s3=%s",
		cfg.Role, cfg.NodeID, len(cfg.TokenKeyRing), cfg.TokenSignVersion, store.Backend(), cfg.RedactedDatabaseURL(), s3f.ActiveEndpoint())

	var httpSrv *http.Server
	var workerHealthSrv *http.Server

	switch cfg.Role {
	case "api", "all":
		srv := gateway.NewServer(cfg, s3f, store, tc, tokens)
		httpSrv = &http.Server{
			Addr:              cfg.ListenAddr,
			Handler:           srv.Handler(),
			ReadHeaderTimeout: 15 * time.Second,
			IdleTimeout:       120 * time.Second,
			MaxHeaderBytes:    64 << 10,
		}
		go func() {
			display := cfg.ListenAddr
			if strings.HasPrefix(display, ":") {
				display = "127.0.0.1" + display
			}
			log.Printf("[gateway] API listening on http://%s (docs: http://%s/docs, role=%s)", display, display, cfg.Role)
			if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Fatalf("http server error: %v", err)
			}
		}()
		if cfg.Role == "all" {
			tc.StartWorkers(ctx)
		}

	case "worker":
		tc.StartWorkers(ctx)
		if cfg.WorkerHealthAddr != "" {
			workerHealthSrv = &http.Server{
				Addr:              cfg.WorkerHealthAddr,
				Handler:           tc.WorkerHealthHandler(),
				ReadHeaderTimeout: 5 * time.Second,
				ReadTimeout:       10 * time.Second,
				WriteTimeout:      15 * time.Second,
				IdleTimeout:       60 * time.Second,
				MaxHeaderBytes:    16 << 10,
			}
			go func() {
				log.Printf("[gateway/worker] health probe listening on %s (/healthz)", cfg.WorkerHealthAddr)
				if err := workerHealthSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
					log.Printf("[gateway/worker] health probe error: %v", err)
				}
			}()
		}
	}

	<-ctx.Done()
	log.Printf("[gateway] SIGTERM received (role=%s node=%s); initiating graceful shutdown...", cfg.Role, cfg.NodeID)

	if httpSrv != nil {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 15*time.Second)
		_ = httpSrv.Shutdown(shutCtx)
		shutCancel()
	}

	if cfg.Role == "worker" || cfg.Role == "all" {
		if active := tc.ActiveJobs(); active > 0 {
			log.Printf("[gateway/worker] draining %d active transcode job(s) (timeout=%s)...", active, cfg.DrainTimeout)
		}
		if err := tc.WaitDrain(cfg.DrainTimeout); err != nil {
			log.Printf("[gateway/worker] drain warning: %v", err)
		} else {
			log.Printf("[gateway/worker] all in-flight jobs drained cleanly")
		}
	}

	if workerHealthSrv != nil {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = workerHealthSrv.Shutdown(shutCtx)
		shutCancel()
	}
}
