// Command sealpost seals artifacts and posts them to a sink.
package main

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/spf13/cobra"
)

// usageError is a mistake in the command line that only the command itself can
// detect.
type usageError string

func (e usageError) Error() string { return string(e) }

// runError is a failure of a command that was called correctly.
type runError struct{ error }

func (e runError) Unwrap() error { return e.error }

// runE marks what fails while a command runs as a runError. All other errors
// come from cobra rejecting the flags or arguments, which exits with 2.
func runE(f func(cmd *cobra.Command, args []string) error) func(*cobra.Command, []string) error {
	return func(cmd *cobra.Command, args []string) error {
		err := f(cmd, args)
		var usage usageError
		if err == nil || errors.As(err, &usage) {
			return err
		}
		return runError{err}
	}
}

func newRoot() *cobra.Command {
	root := &cobra.Command{
		Use:           "sealpost <command>",
		Short:         "Seal artifacts and post them anywhere",
		SilenceErrors: true, // run prints them
		SilenceUsage:  true,
		// Without this, cobra shows the help and exits 0 when it finds no
		// command, for example in `sealpost -- ship --all`.
		RunE: func(*cobra.Command, []string) error {
			return usageError("no command given")
		},
		DisableFlagsInUseLine: true,
	}
	root.AddCommand(newShip(), newProduce(), newRetry(), newRestore(), newVerify(), newServe())
	return root
}

// run returns the exit code: 1 for a failure, 2 for wrong usage.
func run(args []string, stdout, stderr io.Writer) int {
	root := newRoot()
	root.SetOut(stdout)
	root.SetErr(stderr)
	if len(args) == 0 {
		root.SetOut(stderr)
		_ = root.Help()
		return 2
	}
	root.SetArgs(args)
	cmd, err := root.ExecuteC()
	if err == nil {
		return 0
	}
	fmt.Fprintln(stderr, "sealpost:", err)
	var failed runError
	if errors.As(err, &failed) {
		return 1
	}
	fmt.Fprintf(stderr, "usage: %s\nRun '%s --help' for details.\n", cmd.UseLine(), cmd.CommandPath())
	return 2
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}
