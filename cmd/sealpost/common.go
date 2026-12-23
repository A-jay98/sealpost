package main

import (
	"context"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/a-jay98/sealpost/internal/config"
	"github.com/a-jay98/sealpost/internal/core"
	"github.com/a-jay98/sealpost/plugin"
	_ "github.com/a-jay98/sealpost/plugins/all"
)

const errNoConfig = usageError("--config (or $SEALPOST_CONFIG) is required")

func signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

func configFlag(cmd *cobra.Command, path *string) {
	cmd.Flags().StringVar(path, "config", os.Getenv("SEALPOST_CONFIG"), "config file (default $SEALPOST_CONFIG)")
}

func logger(stderr io.Writer) *slog.Logger {
	return slog.New(slog.NewTextHandler(stderr, nil))
}

func openCore(cfgPath string, stderr io.Writer) (*core.Core, *config.Config, error) {
	if cfgPath == "" {
		return nil, nil, errNoConfig
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return nil, nil, err
	}
	c, err := core.New(cfg, core.Options{Logger: logger(stderr), Secrets: plugin.SecretsFromEnv()})
	return c, cfg, err
}
