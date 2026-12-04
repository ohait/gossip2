package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ohait/forego/utils/prom"
	"github.com/ohait/gossip2/enc"
	lib "github.com/ohait/gossip2/lib"
	gossip "github.com/ohait/gossip2/net"
)

func main() {
	listenAddr := flag.String("l", "", "listen address (host:port, :port, or host)")
	metricsAddr := flag.String("metrics", "", "HTTP address for /metrics and /healthz (e.g. :8080); empty disables it")
	lockGrace := flag.Duration("lock-grace", lib.DefaultGrace, "quarantine window after a lock lease expires")
	flag.Parse()

	args := flag.Args()

	// folder is required
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: gossip2 [-l addr] [-metrics addr] folder")
		os.Exit(1)
	}
	folder := args[0]

	// Parse listen address with defaults: host=localhost, port=1337
	addr := *listenAddr
	var host, port string
	if addr != "" {
		if strings.Contains(addr, ":") {
			parts := strings.SplitN(addr, ":", 2)
			host = parts[0]
			port = parts[1]
			if port == "" {
				port = "1337"
			}
		} else {
			host = addr
			port = "1337"
		}
	} else {
		host = "localhost"
		port = "1337"
	}

	// Validate port
	if _, err := strconv.Atoi(port); err != nil {
		log.Fatalf("invalid port: %v", err)
	}

	listenAddrParsed := net.JoinHostPort(host, port)

	// Create the client (which manages logs)
	client, err := lib.Config{Folder: folder, LockGrace: *lockGrace}.New()
	if err != nil {
		log.Fatalf("failed to create client: %v", err)
	}

	// Create and start the server
	server := &gossip.Server{
		Client: client,
	}

	// Start the HTTP metrics/health server when requested
	if *metricsAddr != "" {
		go func() {
			if err := startHTTP(*metricsAddr); err != nil {
				enc.LOG("http server error: %v", err)
				os.Exit(1)
			}
		}()
	}

	enc.LOG("starting server on %s", listenAddrParsed)
	if err := server.Listen(listenAddrParsed); err != nil {
		log.Fatalf("server error: %v", err)
	}

	// Wait for shutdown signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGQUIT, syscall.SIGTERM)
	enc.LOG("press Ctrl+C to quit")
	<-quit
	enc.LOG("shutting down...")
	server.Shutdown()
	time.Sleep(500 * time.Millisecond) // give some time, but we need graceful shutdown later
}

// startHTTP serves /metrics (prometheus text format), /healthz and /ready.
// It blocks until the process exits; errors are fatal because a metrics
// endpoint that silently died is worse than one that never started.
func startHTTP(addr string) error {
	mux := http.NewServeMux()
	mux.Handle("/metrics", prom.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	enc.LOG("http server listening on %s", addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return fmt.Errorf("http server: %w", err)
	}
	return nil
}
