package main

import (
	"io"
)

func cmdServe(args []string, stdout, stderr io.Writer) error {
	fs, cfgPath := newFlags("serve", stderr)
	if err := parse(fs, args); err != nil {
		return err
	}
	c, _, err := openCore(*cfgPath, stderr)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	ctx, stop := signalContext()
	defer stop()
	return c.Serve(ctx)
}
