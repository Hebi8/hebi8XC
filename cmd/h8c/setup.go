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
	"syscall"

	"github.com/Hebi8/hebi8XC/internal/node"
	"github.com/Hebi8/hebi8XC/internal/setup"
)

// Factories replaced in tests so CLI tests never touch real home directories,
// binaries, or OS service managers.
var (
	newSkillManager = func() *setup.SkillManager {
		return &setup.SkillManager{}
	}
	newServiceManager = func(dir string, explicitDataDir bool) *setup.ServiceManager {
		return &setup.ServiceManager{
			DataDir:         dir,
			ExplicitDataDir: explicitDataDir,
			ControlSocket:   filepath.Join(dir, node.ControlSocket),
		}
	}
	newUninstaller = func(dir string, explicitDataDir bool) *setup.Uninstaller {
		return &setup.Uninstaller{
			DataDir: dir,
			Service: newServiceManager(dir, explicitDataDir),
			Skills:  newSkillManager(),
		}
	}
)

type skillMode int

const (
	skillModeInstall skillMode = iota
	skillModeDisable
	skillModeRefresh
)

func runSetup(args []string, out io.Writer) error {
	return runSkillCommand("setup", true, skillModeInstall, args, out)
}

func runEnable(args []string, out io.Writer) error {
	return runSkillCommand("enable", false, skillModeInstall, args, out)
}

func runDisable(args []string, out io.Writer) error {
	return runSkillCommand("disable", false, skillModeDisable, args, out)
}

func runSkillCommand(cmdName string, allowModeFlags bool, defaultMode skillMode, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("h8c "+cmdName, flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var uninstall, refresh bool
	if allowModeFlags {
		fs.BoolVar(&uninstall, "uninstall", false, "remove installed h8c SKILL.md files")
		fs.BoolVar(&refresh, "refresh", false, "update SKILL.md only for clients where it is already installed")
	}
	dryRun := fs.Bool("dry-run", false, "report planned changes without modifying disk")
	asJSON := fs.Bool("json", false, "print JSON")
	rest, err := parseAnywhere(fs, args)
	if err != nil {
		return err
	}
	if len(rest) > 1 {
		if allowModeFlags {
			return errors.New("want: h8c setup [claude|codex|antigravity|all] [--uninstall] [--refresh] [--dry-run] [--json]")
		}
		return fmt.Errorf("want: h8c %s [claude|codex|antigravity|all] [--dry-run] [--json]", cmdName)
	}
	if uninstall && refresh {
		return errors.New("cannot combine --uninstall and --refresh")
	}
	mode := defaultMode
	switch {
	case uninstall:
		mode = skillModeDisable
	case refresh:
		mode = skillModeRefresh
	}
	target := ""
	if len(rest) == 1 {
		target = rest[0]
	}
	opts := setup.SkillOptions{Target: target, DryRun: *dryRun}
	mgr := newSkillManager()
	var res setup.SkillResult
	switch mode {
	case skillModeDisable:
		res, err = mgr.Disable(opts)
	case skillModeRefresh:
		res, err = mgr.Refresh(opts)
	default:
		res, err = mgr.Install(opts)
	}
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(out, res)
	}
	setup.WriteSkillSummary(out, res, mode == skillModeRefresh)
	return nil
}

func runService(dir string, explicitDataDir bool, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("h8c service", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var opts setup.ServiceInstallOptions
	asJSON := fs.Bool("json", false, "print JSON")
	fs.StringVar(&opts.Bin, "bin", "", "path to h8c executable (default: current binary)")
	fs.StringVar(&opts.WakeCLI, "wake-cli", "", "path to wake-cli executable")
	fs.BoolVar(&opts.Archive, "archive", false, "run the service node with --archive")
	fs.StringVar(&opts.Web, "web", "", "web interface address (127.0.0.1, localhost, or [::1], and a port) or none")
	fs.StringVar(&opts.Listen, "listen", "", "peer listen address HOST:PORT")
	fs.Func("peer", "static peer HOST[:PORT]; may be repeated", func(v string) error {
		opts.Peers = append(opts.Peers, v)
		return nil
	})
	fs.BoolVar(&opts.NoStart, "no-start", false, "install the service definition without starting it")
	fs.BoolVar(&opts.DryRun, "dry-run", false, "report planned changes without modifying disk or service manager")

	rest, err := parseAnywhere(fs, args)
	if err != nil {
		return err
	}
	if len(rest) != 1 {
		return errors.New("want: h8c service <install|uninstall|start|stop|status> [flags] [--json]")
	}
	action := rest[0]
	switch action {
	case "install", "uninstall", "start", "stop", "status":
	default:
		return fmt.Errorf("unknown service action %q; want install, uninstall, start, stop, or status", action)
	}

	var badFlag string
	fs.Visit(func(f *flag.Flag) {
		if badFlag != "" {
			return
		}
		switch action {
		case "install":
			// All flags are valid for install.
		case "uninstall":
			if f.Name != "dry-run" && f.Name != "json" {
				badFlag = f.Name
			}
		default: // start, stop, status
			if f.Name != "json" {
				badFlag = f.Name
			}
		}
	})
	if badFlag != "" {
		return fmt.Errorf("flag --%s is not valid for \"h8c service %s\"", badFlag, action)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	mgr := newServiceManager(dir, explicitDataDir)
	var res setup.ServiceResult
	switch action {
	case "install":
		res, err = mgr.Install(ctx, opts)
	case "uninstall":
		res, err = mgr.Uninstall(ctx, opts.DryRun)
	case "start":
		res, err = mgr.Start(ctx)
	case "stop":
		res, err = mgr.Stop(ctx)
	case "status":
		res, err = mgr.Status(ctx)
	}
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(out, res)
	}
	setup.WriteServiceSummary(out, res)
	return nil
}

func runUninstall(dir string, explicitDataDir bool, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("h8c uninstall", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var opts setup.UninstallOptions
	asJSON := fs.Bool("json", false, "print JSON")
	fs.BoolVar(&opts.Purge, "purge", false, "also delete the data directory (including node.key and sessions.db)")
	fs.BoolVar(&opts.KeepConfigs, "keep-configs", false, "keep installed agent SKILL.md files")
	fs.BoolVar(&opts.Yes, "yes", false, "confirm --purge without prompting")
	fs.BoolVar(&opts.DryRun, "dry-run", false, "report planned removals without modifying disk or service manager")
	fs.StringVar(&opts.Bin, "bin", "", "path to h8c binary to remove (default: current executable)")

	rest, err := parseAnywhere(fs, args)
	if err != nil {
		return err
	}
	if len(rest) != 0 {
		return errors.New("want: h8c uninstall [--purge] [--keep-configs] [--yes] [--dry-run] [--bin PATH] [--json]")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	res, err := newUninstaller(dir, explicitDataDir).Run(ctx, opts)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(out, res)
	}
	setup.WriteUninstallSummary(out, res)
	return nil
}
