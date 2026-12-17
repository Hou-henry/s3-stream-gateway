package main

import (
	"context"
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

	cfg := gateway.LoadConfig()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	db, err := gateway.OpenDB(cfg.DBPath())
	if err != nil {
		log.Fatalf("open sqlite db (%s): %v", cfg.DBPath(), err)
	}
	defer db.Close()

	tokens, err := gateway.NewTokenCodec(cfg.PlayTokenKey)
	if err != nil {
		log.Fatalf("init play token codec: %v", err)
	}

	s3f := gateway.NewS3Factory(cfg)
	tc := gateway.NewTranscoder(cfg, s3f, db)
	srv := gateway.NewServer(cfg, s3f, db, tc, tokens)

	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 15 * time.Second,
	}

	go func() {
		display := cfg.ListenAddr
		if strings.HasPrefix(display, ":") {
			display = "127.0.0.1" + display
		}
		log.Printf("[gateway] S3 Stream Gateway listening on http://%s (docs: http://%s/docs, S3=%s)",
			display, display, s3f.ActiveEndpoint())
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("[gateway] shutting down...")
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutCancel()
	_ = httpSrv.Shutdown(shutCtx)
}
