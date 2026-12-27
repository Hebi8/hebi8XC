// Command h8c runs and inspects a hebi8XC node.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"os/user"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/Hebi8/hebi8XC/internal/buildinfo"
	"github.com/Hebi8/hebi8XC/internal/control"
	"github.com/Hebi8/hebi8XC/internal/datadir"
	"github.com/Hebi8/hebi8XC/internal/discovery"
	"github.com/Hebi8/hebi8XC/internal/github"
	"github.com/Hebi8/hebi8XC/internal/identity"
	"github.com/Hebi8/hebi8XC/internal/node"
	"github.com/Hebi8/hebi8XC/internal/peers"
	"github.com/Hebi8/hebi8XC/internal/roster"
	"github.com/Hebi8/hebi8XC/internal/sshkey"
	"github.com/Hebi8/hebi8XC/internal/web"
)

const usage = `usage: h8c [--data-dir DIR] <command>

  name [NEW NAME]        show or set this node's name
  login                  log in to GitHub and register this node's key there
  up [--listen ADDR] [--peer HOST[:PORT]]... [--discover LIST] [--user ID]
     [--wake-db PATH] [--wake-cli PATH] [--web ADDR|none]
     [--archive] [--copy-cache-mb N] [--webchat]
                         run the node in the foreground
  peers [--json]         list the nodes the running node knows
  id                     show this node's id, name, public key and account
  sessions [--node N] [--agent A] [--project P] [--since WHEN] [--limit N] [--json] [TEXT]...
                         list the agent sessions of all nodes, newest first
  export [--epoch E] [--after N] [--since W] [--ack N] [--limit N] --json
                         export local snapshots; W is Unix milliseconds
  search [TERM...] [--file PATH] [--op change|delete|read|any] [--failed]
         [--tool NAME] [--kind K] [--errors] [--agent A] [--project P] [--node N]
         [--since WHEN] [--until WHEN] [--limit N] [--by-session] [--json]
                         search message text, thinking and calls across nodes
  show [NODE/]KEY [--after ID] [--limit N] [--all] [--json]
       [--around ID --before N --after N [--rev R]]
                         read a session; the first column of "sessions" is NODE/KEY
  forget [NODE/]KEY [--json]
                         purge a session from this node, its origin and archive nodes
  mcp                    run a read-only MCP server over stdio (sessions, search, show)
  web                    print the link that opens the web interface in a browser
  roster                 list the trusted keys and where they come from
  roster refresh         fetch the GitHub roster now
  trust add <key>        trust a node's public key by hand (the "key" line of h8c id)
  trust list             list the keys trusted by hand
  trust remove <key|comment|fingerprint>
  setup [claude|codex|antigravity|all] [--uninstall] [--refresh] [--dry-run] [--json]
                         install, refresh, or remove the embedded h8c SKILL.md for coding agents
  enable [claude|codex|antigravity|all] [--dry-run] [--json]
                         install or update the embedded h8c SKILL.md for coding agents
  disable [claude|codex|antigravity|all] [--dry-run] [--json]
                         remove installed h8c SKILL.md files from coding agents
  service <install|uninstall|start|stop|status> [flags] [--json]
                         manage the OS background service for h8c
  uninstall [--purge] [--keep-configs] [--yes] [--dry-run] [--bin PATH] [--json]
                         remove the h8c service, agent skills, binary, and optionally data directory
  update [--check] [--version TAG] [--force] [--no-restart] [--codesign IDENTITY] [--json]
                         update h8c from GitHub Releases
  version [--json]       show the version, commit and protocol of this h8c
`

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "h8c:", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	global := flag.NewFlagSet("h8c", flag.ContinueOnError)
	global.Usage = func() { fmt.Fprint(global.Output(), usage) }
	dataDir := global.String("data-dir", "", "")
	if err := global.Parse(args); err != nil {
		return err
	}
	explicitDataDir := false
	global.Visit(func(f *flag.Flag) {
		if f.Name == "data-dir" {
			explicitDataDir = true
		}
	})
	if explicitDataDir {
		if strings.TrimSpace(*dataDir) == "" {
			return errors.New("--data-dir cannot be empty")
		}
	} else {
		base, err := os.UserConfigDir()
		if err != nil {
			return err
		}
		*dataDir = filepath.Join(base, "hebi8xc")
	}

	args = global.Args()
	if len(args) == 0 {
		return errors.New("missing command\n" + usage)
	}
	switch args[0] {
	case "peers":
		return listPeers(*dataDir, args[1:], out)
	case "version":
		return showVersion(args[1:], out)
	case "web":
		return webLink(*dataDir, out)
	case "search":
		return searchSessions(*dataDir, args[1:], out)
	case "sessions":
		return listSessions(*dataDir, args[1:], out)
	case "export":
		return exportSessions(*dataDir, args[1:], out)
	case "show":
		return showSession(*dataDir, args[1:], out)
	case "forget":
		return forgetSession(*dataDir, args[1:], out)
	case "mcp":
		return runMCP(*dataDir, args[1:], out)
	case "update":
		return runUpdate(*dataDir, args[1:], out)
	case "setup":
		return runSetup(args[1:], out)
	case "enable":
		return runEnable(args[1:], out)
	case "disable":
		return runDisable(args[1:], out)
	case "service":
		return runService(*dataDir, explicitDataDir, args[1:], out)
	case "uninstall":
		return runUninstall(*dataDir, explicitDataDir, args[1:], out)
	case "up", "id", "name", "trust", "login", "roster":
	default:
		return fmt.Errorf("unknown command %q\n%s", args[0], usage)
	}

	// The remaining commands read or write files in the data directory.
	if err := datadir.Ensure(*dataDir); err != nil {
		return err
	}
	switch args[0] {
	case "up":
		return up(*dataDir, args[1:])
	case "id":
		return showID(*dataDir, out)
	case "name":
		return nodeName(*dataDir, args[1:], out)
	case "login":
		return login(*dataDir, out)
	case "roster":
		return showRoster(*dataDir, args[1:], out)
	default:
		return trust(*dataDir, args[1:], out)
	}
}

// upOptions are the flags of h8c up.
type upOptions struct {
	listen      string
	user        string
	static      []string
	discover    string
	wakeDB      string
	wakeCLI     string
	acpDir      string
	cliDir      string
	web         string // "" and "none" leave the web interface off
	webchat     bool
	archive     bool
	copyCacheMB int
}

func up(dir string, args []string) error {
	var o upOptions
	fs := flag.NewFlagSet("h8c up", flag.ContinueOnError)
	fs.StringVar(&o.listen, "listen", ":"+strconv.Itoa(node.DefaultPort), "address the peer link listens on")
	fs.StringVar(&o.user, "user", "", "without a GitHub login: user id shared by all of your nodes (default: OS user name)")
	fs.StringVar(&o.discover, "discover", "mdns,tailscale", "automatic discovery sources: mdns, tailscale, none")
	fs.StringVar(&o.wakeDB, "wake-db", "", "session index of this machine (default: where Wake keeps it)")
	fs.StringVar(&o.acpDir, "acp-dir", "", "Antigravity ACP conversations directory (default: ~/.gemini/antigravity-acp/conversations)")
	fs.StringVar(&o.cliDir, "cli-dir", "", "Antigravity CLI conversations directory (default: ~/.gemini/antigravity-cli/conversations)")
	fs.StringVar(&o.wakeCLI, "wake-cli", "", "wake-cli, to keep the index current (default: the one on PATH)")
	fs.StringVar(&o.web, "web", "127.0.0.1:"+strconv.Itoa(node.DefaultPort+1),
		"address of the web interface: 127.0.0.1, localhost or [::1], and a port; none turns it off")
	fs.BoolVar(&o.webchat, "webchat", true, "accept webchat sessions on the local control socket")
	fs.BoolVar(&o.archive, "archive", false, "run this node as an archive (full mirror) node")
	fs.IntVar(&o.copyCacheMB, "copy-cache-mb", 256, "maximum size in MiB of cached peer copies on a non-archive node (0 disables eviction)")
	fs.Func("peer", "address of another node, HOST[:PORT]; may be repeated", func(v string) error {
		if _, _, err := net.SplitHostPort(v); err != nil {
			v = net.JoinHostPort(v, strconv.Itoa(node.DefaultPort))
		}
		o.static = append(o.static, v)
		return nil
	})
	if err := fs.Parse(args); err != nil {
		return err
	}
	if o.copyCacheMB < 0 {
		return errors.New("--copy-cache-mb must be non-negative")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	n, closeNode, err := openNode(ctx, dir, o, log)
	if err != nil {
		return err
	}
	defer closeNode()
	n.Run(ctx)
	log.Info("node down")
	return nil
}

// openNode builds the node of a data directory: identity, rosters, peer
// table, listeners and discovery sources. The returned function releases
// what the node holds in the directory; call it after the node has stopped.
func openNode(ctx context.Context, dir string, o upOptions, log *slog.Logger) (*node.Node, func(), error) {
	webOn := o.web != "" && o.web != "none"
	if webOn {
		if err := web.LoopbackAddr(o.web); err != nil {
			return nil, nil, err
		}
	}
	account, loggedIn, err := github.LoadAccount(filepath.Join(dir, node.AccountFile))
	if err != nil {
		return nil, nil, err
	}
	userID := o.user
	switch {
	case loggedIn && userID != "":
		return nil, nil, fmt.Errorf("--user does not apply: this node is logged in to GitHub as %s", account.Login)
	case loggedIn:
		userID = account.User()
	case userID == "":
		u, err := user.Current()
		if err != nil {
			return nil, nil, fmt.Errorf("cannot determine the OS user, pass --user: %w", err)
		}
		// Windows reports DOMAIN\name.
		userID = u.Username[strings.LastIndex(u.Username, `\`)+1:]
	}

	// One node per data directory. Holding the lock is also what allows
	// control.Listen to clear a socket left behind by a crash.
	unlock, err := datadir.Lock(dir)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: %w", dir, err)
	}
	socket := filepath.Join(dir, node.ControlSocket)
	var ctl, ln, webLn net.Listener
	var closers []func()
	release := func() {
		if ln != nil {
			ln.Close()
		}
		if webLn != nil {
			webLn.Close()
		}
		if ctl != nil {
			ctl.Close()
			os.Remove(socket)
		}
		for _, c := range closers {
			c()
		}
		unlock()
	}
	fail := func(err error) (*node.Node, func(), error) {
		release()
		return nil, nil, err
	}

	ident, err := identity.Load(dir)
	if err != nil {
		return fail(err)
	}
	trusted, err := roster.OpenFile(filepath.Join(dir, node.RosterFile))
	if err != nil {
		return fail(err)
	}
	var remote roster.Roster
	if loggedIn {
		remote, err = openGitHubRoster(dir, account, func(warning error) { log.Warn(warning.Error()) })
		if err != nil {
			return fail(err)
		}
	}
	table, err := peers.Load(filepath.Join(dir, node.PeersFile), time.Now, node.OfflineAfter)
	if err != nil {
		return fail(err)
	}
	svc, closeSessions, err := openSessions(dir, o, ident, log)
	if err != nil {
		return fail(err)
	}
	closers = append(closers, closeSessions)
	if ctl, err = control.Listen(socket); err != nil {
		return fail(err)
	}
	if ln, err = net.Listen("tcp", o.listen); err != nil {
		return fail(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	tag := discovery.NetworkTag(userID)

	// The web interface is a convenience. A port that is taken costs the
	// page, not the node.
	webToken := ""
	if webOn {
		if webToken, err = web.LoadToken(filepath.Join(dir, node.WebTokenFile)); err != nil {
			return fail(err)
		}
		if webLn, err = net.Listen("tcp", o.web); err != nil {
			log.Warn("the web interface is off: cannot listen on "+o.web, "err", err)
			webLn = nil
		}
	}

	sources := []discovery.Source{
		discovery.Func(discovery.Remembered, table.Addrs),
		discovery.StaticSource(o.static),
	}
	for _, name := range strings.Split(o.discover, ",") {
		switch name {
		case discovery.MDNS:
			mdns, err := discovery.StartMDNS(ctx, ident.ID, port, tag)
			if err != nil {
				log.Warn("mDNS discovery is off", "err", err)
				continue
			}
			sources = append(sources, mdns)
		case discovery.Tailscale:
			sources = append(sources, discovery.NewTailscaleSource(node.DefaultPort))
		case "none", "":
		default:
			return fail(fmt.Errorf("unknown discovery source %q", name))
		}
	}

	n, err := node.New(node.Config{
		Identity: ident,
		User:     userID,
		Local:    trusted,
		Remote:   remote,
		Table:    table,
		Sources:  sources,
		Sessions: svc,
		Listener: ln,
		Control:  ctl,
		Web:      webLn,
		WebToken: webToken,
		Now:      time.Now,
		Log:      log,
	})
	if err != nil {
		return fail(err)
	}
	attrs := []any{"name", ident.Name, "id", ident.ID, "listen", ln.Addr().String(),
		"user", userID, "network_tag", tag, "discover", o.discover, "keys_added_by_hand", len(trusted.Entries())}
	if loggedIn {
		attrs = append(attrs, "github", account.Login)
	}
	if webLn != nil {
		attrs = append(attrs, "web", webLn.Addr().String())
	}
	if o.archive {
		attrs = append(attrs, "archive", true)
	}
	log.Info("node up", attrs...)
	return n, release, nil
}

// webLink prints the link that opens the web interface of the running
// node. The link carries the token; the page trades it for a cookie and
// goes on without it.
func webLink(dir string, out io.Writer) error {
	var st node.Status
	if err := control.Dial(filepath.Join(dir, node.ControlSocket)).Get(context.Background(), "/v1/status", &st); err != nil {
		return err
	}
	if st.Web == "" {
		return errors.New("the web interface of this node is off: it was started with --web none, or its port was taken (see the log of h8c up)")
	}
	token, err := web.ReadToken(filepath.Join(dir, node.WebTokenFile))
	if err != nil {
		return err
	}
	fmt.Fprintln(out, web.URL(st.Web, token))
	return nil
}

// showVersion prints which build this is and which protocol it speaks.
func showVersion(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("h8c version", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	asJSON := fs.Bool("json", false, "print JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("want: h8c version [--json]")
	}
	commit := buildinfo.Commit()
	if commit == "" {
		commit = "unknown"
	}
	if *asJSON {
		return printJSON(out, struct {
			Version  string `json:"version"`
			Commit   string `json:"commit"`
			Protocol int    `json:"protocol"`
		}{
			Version:  buildinfo.Version(),
			Commit:   commit,
			Protocol: node.Protocol,
		})
	}
	fmt.Fprintf(out, "h8c %s\ncommit %s\nprotocol %d\n", buildinfo.Version(), commit, node.Protocol)
	return nil
}

// peerView is a peer as h8c peers --json prints it: what the node keeps
// about it, the protocol it speaks even if it did not say, and whether
// that is the protocol of this node.
type peerView struct {
	peers.Peer
	Protocol   int  `json:"protocol"`
	Compatible bool `json:"compatible"`
}

func listPeers(dir string, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("h8c peers", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "print JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	ctl := control.Dial(filepath.Join(dir, node.ControlSocket))
	var self node.Status
	if err := ctl.Get(context.Background(), "/v1/status", &self); err != nil {
		return err
	}
	var list []peers.Peer
	if err := ctl.Get(context.Background(), "/v1/peers", &list); err != nil {
		return err
	}
	views := make([]peerView, len(list))
	for i, p := range list {
		views[i] = peerView{Peer: p, Protocol: p.Speaks(), Compatible: p.Speaks() == self.Protocol}
	}
	if *asJSON {
		return printJSON(out, struct {
			Self  node.Status `json:"self"`
			Peers []peerView  `json:"peers"`
		}{self, views})
	}

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "NAME\tID\tSTATE\tLAST SEEN\tVIA\tBUILD\tADDRESSES")
	for _, p := range views {
		state := "offline"
		if p.Online {
			state = "online"
		}
		if p.Archive {
			state += " (archive)"
		}
		addrs := make([]string, len(p.Addrs))
		for i, a := range p.Addrs {
			addrs[i] = a.Addr
		}
		slices.Sort(addrs)
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n", p.Name, p.ID, state,
			p.LastSeen.Local().Format(time.DateTime), strings.Join(p.Sources, ","),
			build(p.Version, p.Protocol, self.Protocol), strings.Join(addrs, " "))
	}
	return tw.Flush()
}

// build describes the build a peer runs, in the short form: the table has
// little room, and peers --json has the whole version. A peer that did not
// say runs one from before nodes reported their version; those all speak
// protocol 1.
func build(version string, speaks, ours int) string {
	version = buildinfo.Short(version)
	if version == "" {
		version = "unknown"
	}
	text := fmt.Sprintf("%s, protocol %d", version, speaks)
	if speaks != ours {
		text += fmt.Sprintf(" (incompatible: this node speaks %d)", ours)
	}
	return text
}

func showID(dir string, out io.Writer) error {
	ident, err := identity.Load(dir)
	if err != nil {
		return err
	}
	account, err := accountLine(dir)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "id      %s\nname    %s\nkey     %s %s\ngithub  %s\n",
		ident.ID, ident.Name, sshkey.Marshal(ident.Public()), ident.Name, account)
	return nil
}

// nodeName shows the node's name or, given one, changes it. The name is
// what other nodes list this one under and part of the title of its key on
// GitHub.
func nodeName(dir string, args []string, out io.Writer) error {
	ident, err := identity.Load(dir)
	if err != nil {
		return err
	}
	if len(args) == 0 {
		fmt.Fprintln(out, ident.Name)
		return nil
	}
	name := strings.TrimSpace(strings.Join(args, " "))
	if name == "" {
		return errors.New("the name cannot be empty")
	}
	if name == ident.Name {
		fmt.Fprintf(out, "This node is already called %q.\n", name)
		return nil
	}
	if err := identity.SetName(dir, name); err != nil {
		return err
	}
	fmt.Fprintf(out, "This node is now called %q.\n", name)

	var running node.Status
	if control.Dial(filepath.Join(dir, node.ControlSocket)).Get(context.Background(), "/v1/status", &running) == nil {
		fmt.Fprintln(out, "A node is running here under the old name; restart h8c up to use the new one.")
	}
	if _, loggedIn, err := github.LoadAccount(filepath.Join(dir, node.AccountFile)); err != nil {
		return err
	} else if loggedIn {
		fmt.Fprintf(out, "On GitHub this node's key keeps the title it was registered under, old name included, and that title is public. To change it, delete the key at %s and run h8c login again.\n", keySettingsURL)
	}
	return nil
}

func trust(dir string, args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("want: h8c trust add|list|remove")
	}
	trusted, err := roster.OpenFile(filepath.Join(dir, node.RosterFile))
	if err != nil {
		return err
	}
	// A key line contains spaces; accept it quoted or as separate arguments.
	arg := strings.Join(args[1:], " ")
	switch args[0] {
	case "list":
		for _, e := range trusted.Entries() {
			fmt.Fprintln(out, strings.TrimSpace(sshkey.Marshal(e.Key)+" "+e.Comment))
		}
		return nil
	case "add":
		key, comment, err := sshkey.Parse(arg)
		if err != nil {
			return err
		}
		added, err := trusted.Add(key, comment)
		if err != nil {
			return err
		}
		if !added {
			fmt.Fprintln(out, "already trusted")
			return nil
		}
		fmt.Fprintln(out, "trusted", sshkey.Fingerprint(key), comment)
	case "remove":
		n, err := trusted.Remove(arg)
		if err != nil {
			return err
		}
		if n == 0 {
			return fmt.Errorf("no trusted key matches %q", arg)
		}
		fmt.Fprintln(out, "removed", n)
	default:
		return fmt.Errorf("unknown trust command %q", args[0])
	}

	// Let a running node act on the change now instead of in its next round.
	err = control.Dial(filepath.Join(dir, node.ControlSocket)).Post(context.Background(), "/v1/refresh")
	if err != nil && !errors.Is(err, control.ErrNotRunning) {
		return err
	}
	return nil
}
