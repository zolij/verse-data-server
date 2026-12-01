package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/zolij/verse-data-server/internal/server"
)

func main() {
	path := os.Getenv("CREDENTIALS_FILE")
	if path == "" {
		log.Fatal("CREDENTIALS_FILE is required")
	}
	config := server.DefaultConfig(path)
	config.IntrospectionURL = os.Getenv("WRITER_INTROSPECTION_URL")
	config.IntrospectionClientID = os.Getenv("WRITER_INTROSPECTION_CLIENT_ID")
	config.IntrospectionClientSecret = os.Getenv("WRITER_INTROSPECTION_CLIENT_SECRET")
	config.IntrospectionAudience = os.Getenv("WRITER_INTROSPECTION_AUDIENCE")
	limits := map[string]*int{
		"MAX_CLIENTS":          &config.MaxClients,
		"MAX_STATE_BYTES":      &config.MaxStateBytes,
		"MAX_DEDUP_ENTRIES":    &config.MaxDedupEntries,
		"MAX_WRITERS":          &config.MaxWriters,
		"MAX_READERS":          &config.MaxReaders,
		"READER_BUFFER":        &config.ReaderBuffer,
		"MAX_INFLIGHT_BATCHES": &config.MaxInFlight,
	}
	for name, target := range limits {
		if value := os.Getenv(name); value != "" {
			n, err := strconv.Atoi(value)
			if err != nil || n < 1 {
				log.Fatalf("%s must be a positive integer", name)
			}
			*target = n
		}
	}
	if value := os.Getenv("DEDUP_RETENTION"); value != "" {
		duration, err := time.ParseDuration(value)
		if err != nil || duration < time.Hour {
			log.Fatal("DEDUP_RETENTION must be at least 1h")
		}
		config.DedupRetention = duration
	}
	app, err := server.New(config)
	if err != nil {
		log.Fatal(err)
	}
	defer app.Close()
	httpServer := &http.Server{Addr: ":8080", Handler: app.Handler(), ReadHeaderTimeout: 10 * time.Second, MaxHeaderBytes: 16 << 10}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	go func() {
		<-ctx.Done()
		app.Close()
		shutdown, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdown); err != nil {
			log.Printf("shutdown: %v", err)
		}
	}()
	log.Print("listening on :8080")
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
