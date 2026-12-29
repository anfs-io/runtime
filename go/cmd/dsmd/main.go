// dsmd: the store engine kept resident (lifeboat, anfs-sujq3; keel, anfs-klmu0). Read only.
//
//	dsmd serve [--socket <path>] [--scope host|organisation|space] [--load <store>...]
//	dsmd call [--socket <path>] <method> [<json> | key=value...]
//	dsmd version
//
// serve answers on its socket (the default: the paths register's, <the runtime base>/sockets/dsmd.sock:
// Linux $XDG_RUNTIME_DIR/anfs, macOS the state base, ~/.local/state/anfs; mode 0600), each store loaded on its first ask (--load: at
// once); its scope is machine.yml's dsmd.scope unless --scope (the default organisation). call
// is a client: one request, its result on stdout; an error's code is the exit status (1 when it
// is none of the tools'), its message on stderr; 69 when no dsmd answers.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/anfs-io/runtime/go/internal/dsmd"
)

// version is stamped by the release build (-ldflags "-X main.version=v0.1.0")
var version = "dev"

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "serve":
		os.Exit(serve(os.Args[2:]))
	case "call":
		os.Exit(call(os.Args[2:]))
	case "version":
		fmt.Printf("dsmd %s (sqlite %s)\n", version, dsmd.Version())
	case "help", "-h", "--help":
		fmt.Println("dsmd serve [--socket P] [--scope host|organisation|space] [--load STORE]... | dsmd call [--socket P] <method> [json | key=value...] | dsmd version")
	default:
		usage()
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "dsmd serve [--socket P] [--scope host|organisation|space] [--load STORE]... | dsmd call [--socket P] <method> [json | key=value...] | dsmd version")
	os.Exit(64)
}

type list []string

func (l *list) String() string     { return strings.Join(*l, ",") }
func (l *list) Set(v string) error { *l = append(*l, v); return nil }

func serve(args []string) int {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	sock := fs.String("socket", dsmd.DefaultSocket(os.Getenv), "the socket's path")
	scope := fs.String("scope", "", "host, organisation or space (default: machine.yml's dsmd.scope, else organisation)")
	var load list
	fs.Var(&load, "load", "a store to load at once (repeat)")
	_ = fs.Parse(args)
	logger := log.New(os.Stderr, "", log.LstdFlags)
	sc, err := dsmd.ReadScope(dsmd.MachineYML(os.Getenv))
	if err != nil {
		logger.Printf("dsmd: %v", err)
		return 78
	}
	if *scope != "" {
		switch *scope {
		case "host", "organisation", "space":
		default:
			logger.Printf("dsmd: --scope %q: host, organisation or space", *scope)
			return 64
		}
		sc = dsmd.Scope{Kind: *scope, Where: "--scope"}
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	eng := &dsmd.Engine{Scope: sc, Logf: logger.Printf}
	eng.Start(ctx)
	defer eng.Close()
	srv := &dsmd.Server{Eng: eng, Logf: logger.Printf, Version: version}
	closeL, err := srv.Listen(ctx, *sock)
	if err != nil {
		logger.Printf("dsmd: %v", err)
		return 1
	}
	defer closeL()
	logger.Printf("dsmd: listening on %s (scope %s, from %s)", *sock, sc.Kind, sc.Where)
	for _, s := range load {
		go func(s string) {
			t0 := time.Now()
			info, err := eng.Resolve(ctx, s, "")
			if err == nil {
				_, err = eng.Store(ctx, info)
			}
			if err != nil {
				logger.Printf("dsmd: --load %s: %v", s, err)
				return
			}
			logger.Printf("dsmd: %s ready in %s", s, time.Since(t0).Round(time.Millisecond))
		}(s)
	}
	<-ctx.Done()
	logger.Printf("dsmd: stopping")
	return 0
}

func call(args []string) int {
	fs := flag.NewFlagSet("call", flag.ExitOnError)
	sock := fs.String("socket", dsmd.DefaultSocket(os.Getenv), "the socket's path")
	_ = fs.Parse(args)
	rest := fs.Args()
	if len(rest) < 1 {
		usage()
	}
	params, err := dsmd.ParseParams(rest[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "dsmd call:", err)
		return 64
	}
	c, err := dsmd.Dial(*sock)
	if err != nil {
		fmt.Fprintln(os.Stderr, "dsmd call: no dsmd answers:", err)
		return 69
	}
	defer c.Close()
	res, err := c.Call(rest[0], params)
	if err != nil {
		fmt.Fprintln(os.Stderr, "dsmd:", err)
		var re *dsmd.RPCError
		if errors.As(err, &re) && re.Code > 0 && re.Code < 126 {
			return re.Code
		}
		return 1
	}
	os.Stdout.Write(append(res, '\n'))
	return 0
}
