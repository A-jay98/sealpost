// Command fakebot serves the fake Telegram Bot API on a fixed address. It is
// a test helper (used by the NixOS VM test), not part of the shipped tool.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/a-jay98/sealpost/internal/telegramtest"
)

func main() {
	addr := flag.String("listen", "127.0.0.1:8081", "listen address")
	flag.Parse()
	l, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	f := telegramtest.NewListener(l)
	defer f.Close()
	fmt.Fprintln(os.Stderr, "fakebot listening on", f.URL())
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	<-c
}
