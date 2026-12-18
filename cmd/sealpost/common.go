package main

import (
	"context"
	"flag"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/a-jay98/sealpost/internal/config"
	"github.com/a-jay98/sealpost/internal/core"
	"github.com/a-jay98/sealpost/plugin"
	_ "github.com/a-jay98/sealpost/plugins/all"
)

func signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

func newFlags(name string, stderr io.Writer) (*flag.FlagSet, *string) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfg := fs.String("config", os.Getenv("SEALPOST_CONFIG"), "config file (default $SEALPOST_CONFIG)")
	return fs, cfg
}

func parse(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return err
		}
		return errUsage
	}
	return nil
}

func logger(stderr io.Writer) *slog.Logger {
	return slog.New(slog.NewTextHandler(stderr, nil))
}

func openCore(cfgPath string, stderr io.Writer) (*core.Core, *config.Config, error) {
	if cfgPath == "" {
		return nil, nil, usageErr(stderr, "--config (or $SEALPOST_CONFIG) is required")
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return nil, nil, err
	}
	c, err := core.New(cfg, core.Options{Logger: logger(stderr), Secrets: plugin.SecretsFromEnv()})
	return c, cfg, err
}

func usageErr(stderr io.Writer, msg string) error {
	io.WriteString(stderr, "sealpost: "+msg+"\n")
	return errUsage
}
