package main

import "github.com/spf13/cobra"

func newServe() *cobra.Command {
	var cfgPath string
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Run the interactive status/control listener",
		Args:  cobra.NoArgs,
		RunE: runE(func(cmd *cobra.Command, _ []string) error {
			c, _, err := openCore(cfgPath, cmd.ErrOrStderr())
			if err != nil {
				return err
			}
			defer func() { _ = c.Close() }()
			ctx, stop := signalContext()
			defer stop()
			return c.Serve(ctx)
		}),
	}
	configFlag(cmd, &cfgPath)
	return cmd
}
