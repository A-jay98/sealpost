package main

import (
	"errors"
	"fmt"

	"github.com/spf13/cobra"

	"github.com/a-jay98/sealpost/internal/config"
	"github.com/a-jay98/sealpost/plugins/source/spool"
)

func newShip() *cobra.Command {
	var cfgPath, job string
	var all bool
	cmd := &cobra.Command{
		Use:   "ship [flags] (--job JOB | --all)",
		Short: "Seal pending runs and post them to the configured sinks",
		Args:  cobra.NoArgs,
		RunE: runE(func(cmd *cobra.Command, args []string) error {
			if (job == "") == !all {
				return usageError("give exactly one of --job or --all")
			}
			c, _, err := openCore(cfgPath, cmd.ErrOrStderr())
			if err != nil {
				return err
			}
			defer func() { _ = c.Close() }()
			ctx, stop := signalContext()
			defer stop()
			var names []string
			if job != "" {
				names = []string{job}
			}
			sum, err := c.Ship(ctx, names)
			fmt.Fprintf(cmd.OutOrStdout(), "shipped %d, retrying %d, failed %d, rejected %d\n", sum.Succeeded, sum.Retrying, sum.Failed, sum.Rejected)
			if err != nil {
				return err
			}
			if sum.Failed > 0 || sum.Rejected > 0 {
				return fmt.Errorf("%d run(s) failed finally, %d rejected", sum.Failed, sum.Rejected)
			}
			return nil
		}),
	}
	configFlag(cmd, &cfgPath)
	cmd.Flags().StringVar(&job, "job", "", "ship this job")
	cmd.Flags().BoolVar(&all, "all", false, "ship every job")
	return cmd
}

func newRetry() *cobra.Command {
	var cfgPath string
	var noShip bool
	cmd := &cobra.Command{
		Use:   "retry [flags] <job> <run>",
		Short: "Give a finally failed run another round of attempts",
		Args:  cobra.ExactArgs(2),
		RunE: runE(func(cmd *cobra.Command, args []string) error {
			c, _, err := openCore(cfgPath, cmd.ErrOrStderr())
			if err != nil {
				return err
			}
			defer func() { _ = c.Close() }()
			ctx, stop := signalContext()
			defer stop()
			if err := c.Retry(ctx, args[0], args[1]); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "run %s/%s rescheduled\n", args[0], args[1])
			if noShip {
				return nil
			}
			sum, err := c.Ship(ctx, []string{args[0]})
			fmt.Fprintf(cmd.OutOrStdout(), "shipped %d, retrying %d, failed %d\n", sum.Succeeded, sum.Retrying, sum.Failed)
			if err == nil && sum.Failed > 0 {
				err = errors.New("run failed again")
			}
			return err
		}),
	}
	configFlag(cmd, &cfgPath)
	cmd.Flags().BoolVar(&noShip, "no-ship", false, "only reschedule; do not ship right away")
	return cmd
}

func newProduce() *cobra.Command {
	var cfgPath, runID string
	cmd := &cobra.Command{
		Use:   "produce [flags] <job> -- <command>...",
		Short: "Run a command that writes a run into a job's spool",
		Args:  produceArgs,
		RunE: runE(func(cmd *cobra.Command, args []string) error {
			if cfgPath == "" {
				return errNoConfig
			}
			cfg, err := config.Load(cfgPath)
			if err != nil {
				return err
			}
			if _, ok := cfg.Jobs[args[0]]; !ok {
				return fmt.Errorf("unknown job %q", args[0])
			}
			if cfg.SpoolDir == "" {
				return errors.New("config has no spool_dir")
			}
			ctx, stop := signalContext()
			defer stop()
			id, err := spool.Produce(ctx, spool.ProduceOptions{SpoolDir: cfg.SpoolDir, Job: args[0], RunID: runID, Cmd: args[1:], Stdout: cmd.OutOrStdout(), Stderr: cmd.ErrOrStderr()})
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.ErrOrStderr(), "produced run %s\n", id)
			return nil
		}),
	}
	configFlag(cmd, &cfgPath)
	cmd.Flags().StringVar(&runID, "run", "", "run id (default: <UTC timestamp>-<4 hex>)")
	return cmd
}

// produceArgs wants the job before "--" and the command after it.
func produceArgs(cmd *cobra.Command, args []string) error {
	if cmd.ArgsLenAtDash() != 1 || len(args) < 2 {
		return usageError("give one job, then -- and the command to run")
	}
	return nil
}
