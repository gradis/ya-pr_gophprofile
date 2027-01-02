// Command server starts the GophProfile server.
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/gradis/ya-pr_gophprofile/internal/avatar"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg, err := avatar.LoadConfig()
	if err != nil {
		return err
	}
	logger, shutdown, err := avatar.Telemetry(ctx, false)
	if err != nil {
		return err
	}
	defer shutdown()
	service, err := avatar.New(ctx, cfg, logger)
	if err != nil {
		return err
	}
	defer service.Close()
	return service.Server(ctx)
}
