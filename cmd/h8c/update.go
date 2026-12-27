package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/Hebi8/hebi8XC/internal/node"
	"github.com/Hebi8/hebi8XC/internal/update"
)

// newUpdater constructs the Updater for h8c update; replaced in tests.
var newUpdater = func(dir string) *update.Updater {
	return update.New(dir, filepath.Join(dir, node.ControlSocket))
}

func runUpdate(dir string, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("h8c update", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var opts update.Options
	asJSON := fs.Bool("json", false, "print JSON")
	fs.BoolVar(&opts.Check, "check", false, "check for a newer release without modifying disk or restarting services")
	fs.StringVar(&opts.Version, "version", "", "install a specific release tag (e.g. v0.1.0 or 0.1.0)")
	fs.BoolVar(&opts.Force, "force", false, "replace even if already up to date, newer, or a dirty local build")
	fs.BoolVar(&opts.NoRestart, "no-restart", false, "do not restart the background service after updating")
	fs.StringVar(&opts.CodeSignIdentity, "codesign", "", "macOS code-signing identity to sign the updated binary with")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("want: h8c update [--check] [--version TAG] [--force] [--no-restart] [--codesign IDENTITY] [--json]")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	res, err := newUpdater(dir).Run(ctx, opts)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(out, res)
	}
	writeUpdateSummary(out, res)
	return nil
}

func writeUpdateSummary(out io.Writer, res update.Result) {
	switch {
	case res.CheckOnly:
		switch {
		case res.UpdateAvailable:
			fmt.Fprintf(out, "update available: h8c %s -> %s\n", res.CurrentVersion, res.TargetVersion)
		case res.UpToDate:
			fmt.Fprintf(out, "h8c %s is already up to date (latest %s)\n", res.CurrentVersion, res.TargetVersion)
		default:
			fmt.Fprintf(out, "h8c %s (target %s, no update available)\n", res.CurrentVersion, res.TargetVersion)
		}
	case res.UpToDate && !res.Updated:
		fmt.Fprintf(out, "h8c %s is already up to date\n", res.CurrentVersion)
	case res.Updated:
		fmt.Fprintf(out, "updated h8c %s -> %s (%s)\n", res.CurrentVersion, res.TargetVersion, res.Executable)
		if res.CodeSigned {
			fmt.Fprintf(out, "signed with %q\n", res.CodeSignIdentity)
		}
		if len(res.SkillsRefreshed) > 0 {
			fmt.Fprintf(out, "refreshed agent skills: %s\n", strings.Join(res.SkillsRefreshed, ", "))
		}
		if res.ServiceAction == "restarted" && res.ServiceName != "" {
			fmt.Fprintf(out, "restarted %s\n", res.ServiceName)
		}
	}
	for _, w := range res.Warnings {
		fmt.Fprintf(out, "warning: %s\n", w)
	}
	for _, n := range res.Notes {
		fmt.Fprintf(out, "note: %s\n", n)
	}
}
