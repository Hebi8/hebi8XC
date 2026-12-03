package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/Hebi8/hebi8XC/internal/control"
	"github.com/Hebi8/hebi8XC/internal/mcp"
	"github.com/Hebi8/hebi8XC/internal/node"
)

// mcpStdin is where h8c mcp reads JSON-RPC frames; replaced in tests.
var mcpStdin io.Reader = os.Stdin

func runMCP(dir string, args []string, out io.Writer) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runMCPContext(ctx, dir, args, mcpStdin, out)
}

func runMCPContext(ctx context.Context, dir string, args []string, in io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("h8c mcp", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("want: h8c [--data-dir DIR] mcp")
	}

	socket := filepath.Join(dir, node.ControlSocket)
	srv := mcp.New(mcp.Config{
		Client: control.Dial(socket),
	})
	err := srv.Serve(ctx, in, out)
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
