package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/zolij/verse-data-server/internal/server"
)

func main() {
	path := os.Getenv("CREDENTIALS_FILE")
	if path == "" {
		log.Fatal("CREDENTIALS_FILE is required")
	}
	app, err := server.New(server.DefaultConfig(path))
	if err != nil {
		log.Fatal(err)
	}
	defer app.Close()
	httpServer := &http.Server{Addr: ":8080", Handler: app.Handler(), ReadHeaderTimeout: 10 * time.Second}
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
