package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/zolij/verse-data-server/internal/simulator"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("expected init or run; use init -h or run -h for options")
	}
	switch args[0] {
	case "init":
		flags := flag.NewFlagSet("init", flag.ContinueOnError)
		out := flags.String("out", "", "new credentials file (never overwritten)")
		count := flags.Int("clients", 10, "number of simulated writers (1-256)")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if *out == "" || flags.NArg() != 0 {
			return errors.New("init requires -out and no positional arguments")
		}
		if err := simulator.GenerateCredentials(*out, *count); err != nil {
			return err
		}
		fmt.Printf("Created credentials for %d synthetic writers and one reader.\n", *count)
		return nil
	case "run":
		flags := flag.NewFlagSet("run", flag.ContinueOnError)
		path := flags.String("credentials", "", "demo credentials file")
		endpoint := flags.String("endpoint", "", "receiver WebSocket URL")
		interval := flags.Duration("interval", 5*time.Second, "batch interval (1s-300s)")
		presenceCycle := flags.Duration("presence-cycle", 120*time.Second, "recurring member departure cycle (0 disables; at least 12 batch intervals)")
		insecure := flags.Bool("allow-insecure", false, "allow ws on an isolated demo network")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if *path == "" || *endpoint == "" || flags.NArg() != 0 {
			return errors.New("run requires -credentials and -endpoint and no positional arguments")
		}
		writers, err := simulator.LoadCredentials(*path)
		if err != nil {
			return err
		}
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
		defer stop()
		return simulator.Run(ctx, *endpoint, writers, *interval, *presenceCycle, *insecure)
	default:
		return fmt.Errorf("unknown command %q; expected init or run", args[0])
	}
}
