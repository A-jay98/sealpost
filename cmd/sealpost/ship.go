package main

import (
	"errors"
	"fmt"
	"io"

	"github.com/a-jay98/sealpost/internal/config"
	"github.com/a-jay98/sealpost/plugins/source/spool"
)

func cmdShip(args []string, stdout, stderr io.Writer) error {
	fs, cfgPath := newFlags("ship", stderr)
	job := fs.String("job", "", "ship this job")
	all := fs.Bool("all", false, "ship every job")
	if err := parse(fs, args); err != nil {
		return err
	}
	if (*job == "") == !*all {
		return usageErr(stderr, "give exactly one of --job or --all")
	}
	c, _, err := openCore(*cfgPath, stderr)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	ctx, stop := signalContext()
	defer stop()
	var names []string
	if *job != "" {
		names = []string{*job}
	}
	sum, err := c.Ship(ctx, names)
	fmt.Fprintf(stdout, "shipped %d, retrying %d, failed %d, rejected %d\n", sum.Succeeded, sum.Retrying, sum.Failed, sum.Rejected)
	if err != nil {
		return err
	}
	if sum.Failed > 0 || sum.Rejected > 0 {
		return fmt.Errorf("%d run(s) failed finally, %d rejected", sum.Failed, sum.Rejected)
	}
	return nil
}

func cmdRetry(args []string, stdout, stderr io.Writer) error {
	fs, cfgPath := newFlags("retry", stderr)
	noShip := fs.Bool("no-ship", false, "only reschedule; do not ship right away")
	if err := parse(fs, args); err != nil {
		return err
	}
	if fs.NArg() != 2 {
		return usageErr(stderr, "usage: sealpost retry [--config F] <job> <run>")
	}
	c, _, err := openCore(*cfgPath, stderr)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	ctx, stop := signalContext()
	defer stop()
	if err := c.Retry(ctx, fs.Arg(0), fs.Arg(1)); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "run %s/%s rescheduled\n", fs.Arg(0), fs.Arg(1))
	if *noShip {
		return nil
	}
	sum, err := c.Ship(ctx, []string{fs.Arg(0)})
	fmt.Fprintf(stdout, "shipped %d, retrying %d, failed %d\n", sum.Succeeded, sum.Retrying, sum.Failed)
	if err == nil && sum.Failed > 0 {
		err = errors.New("run failed again")
	}
	return err
}

func cmdProduce(args []string, stdout, stderr io.Writer) error {
	fs, cfgPath := newFlags("produce", stderr)
	runID := fs.String("run", "", "run id (default: <UTC timestamp>-<4 hex>)")
	// Split "<flags> <job> -- cmd..." ourselves: flag stops at the job name.
	var cmd []string
	for i, a := range args {
		if a == "--" {
			args, cmd = args[:i], args[i+1:]
			break
		}
	}
	if err := parse(fs, args); err != nil {
		return err
	}
	if fs.NArg() != 1 || len(cmd) == 0 {
		return usageErr(stderr, "usage: sealpost produce [--config F] [--run ID] <job> -- <command...>")
	}
	if *cfgPath == "" {
		return usageErr(stderr, "--config (or $SEALPOST_CONFIG) is required")
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}
	if _, ok := cfg.Jobs[fs.Arg(0)]; !ok {
		return fmt.Errorf("unknown job %q", fs.Arg(0))
	}
	if cfg.SpoolDir == "" {
		return errors.New("config has no spool_dir")
	}
	ctx, stop := signalContext()
	defer stop()
	id, err := spool.Produce(ctx, spool.ProduceOptions{SpoolDir: cfg.SpoolDir, Job: fs.Arg(0), RunID: *runID, Cmd: cmd, Stdout: stdout, Stderr: stderr})
	if err != nil {
		return err
	}
	fmt.Fprintf(stderr, "produced run %s\n", id)
	return nil
}
