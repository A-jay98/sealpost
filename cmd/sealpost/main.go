// Command sealpost seals artifacts and posts them to a sink.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
)

var errUsage = errors.New("usage error")

type command struct {
	name string
	desc string
	run  func(args []string, stdout, stderr io.Writer) error
}

var commands = []command{
	{"ship", "seal pending runs and post them to the configured sinks", cmdShip},
	{"produce", "run a command that writes a run into a job's spool", cmdProduce},
	{"retry", "give a finally failed run another round of attempts", cmdRetry},
	{"restore", "fetch, decrypt and unpack a sealed run", cmdRestore},
	{"verify", "fetch a sealed run and check its hashes (no key needed)", cmdVerify},
	{"serve", "run the interactive status/control listener", stub("serve")},
}

func stub(name string) func([]string, io.Writer, io.Writer) error {
	return func(args []string, _, stderr io.Writer) error {
		fs := flag.NewFlagSet(name, flag.ContinueOnError)
		fs.SetOutput(stderr)
		if err := fs.Parse(args); err != nil {
			return errUsage
		}
		return fmt.Errorf("%s: not implemented yet", name)
	}
}

func usage(w io.Writer) {
	fmt.Fprintln(w, "usage: sealpost <command> [flags]")
	fmt.Fprintln(w, "\ncommands:")
	for _, c := range commands {
		fmt.Fprintf(w, "  %-8s %s\n", c.name, c.desc)
	}
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	switch args[0] {
	case "-h", "-help", "--help", "help":
		usage(stdout)
		return 0
	}
	for _, c := range commands {
		if c.name != args[0] {
			continue
		}
		if err := c.run(args[1:], stdout, stderr); err != nil {
			if errors.Is(err, errUsage) {
				return 2
			}
			if errors.Is(err, flag.ErrHelp) {
				return 0
			}
			fmt.Fprintln(stderr, "sealpost:", err)
			return 1
		}
		return 0
	}
	fmt.Fprintf(stderr, "sealpost: unknown command %q\n\n", args[0])
	usage(stderr)
	return 2
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}
