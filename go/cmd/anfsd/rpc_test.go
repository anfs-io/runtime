package main

import (
	"bufio"
	"bytes"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/testnats"
)

func TestRPCCommandLine(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", "")
	t.Setenv("ANFS_ANFSD_RPC", "")
	var out, errb bytes.Buffer
	if c := run([]string{"rpc"}, &out, &errb); c != 64 {
		t.Errorf("rpc: exit %d", c)
	}
	for _, args := range [][]string{{"rpc", "bogus"}, {"rpc", "check", "x"}, {"rpc", "serve", "--port", "0"}, {"rpc", "serve", "--grant", "all"}} {
		if c := run(args, &out, &errb); c != 64 {
			t.Errorf("%v: exit %d", args, c)
		}
	}
	out.Reset()
	if c := run([]string{"rpc", "check"}, &out, &errb); c != 0 || out.String() != "anfsd rpc: on\n" {
		t.Errorf("check: %d %q", c, out.String())
	}
	t.Setenv("ANFS_ANFSD_RPC", "off")
	out.Reset()
	if c := run([]string{"rpc", "check"}, &out, &errb); c != 1 || out.String() != "anfsd rpc: off (ANFS_ANFSD_RPC=off)\n" {
		t.Errorf("check off: %d %q", c, out.String())
	}
	t.Setenv("ANFS_ANFSD_RPC", "maybe")
	if c := run([]string{"rpc", "check"}, &out, &errb); c != 1 || !strings.Contains(errb.String(), "ANFS_ANFSD_RPC=maybe: on or off") {
		t.Errorf("check maybe: %d %q", c, errb.String())
	}
}

// a fake anfs ahead of the fakes' on PATH: its __rpctable a table of one tool, its rpc the
// CLI's answer for the rest
const rpcFakeAnfs = `#!/bin/sh
case "$1" in
  __rpctable) printf '{"discover":{"info":{"version":"0.51.0","x-anfs-timeout":60},"methods":[{"name":"t.list","x-anfs-command":"list","x-anfs-tool":"t","x-anfs-grant":"read","params":[{"name":"yes","x-anfs-param":"yes"}]}]},"bins":{"t":"%s/t"},"watch":[]}\n' "$(dirname "$0")" ;;
  rpc) IFS= read -r line; printf '{"jsonrpc":"2.0","id":2,"result":{"cli":"%s"}}\n' "$3" ;;
  *) exit 64 ;;
esac
`

// anfsd run serves the toolkit API: the token line, a method of the table run here, the rest
// the CLI's; SIGTERM ends it
func TestRunServesTheToolkitAPI(t *testing.T) {
	srv := testnats.Start(t, testnats.Users{"anfsd": "pw"})
	h := home(t, srv, "pw")
	bin := build(t)
	_, e := env(t, h)
	fakes := filepath.Join(t.TempDir(), "bin")
	os.MkdirAll(fakes, 0o755)
	os.WriteFile(filepath.Join(fakes, "anfs"), []byte(rpcFakeAnfs), 0o755)
	os.WriteFile(filepath.Join(fakes, "t"), []byte("#!/bin/sh\necho '[{\"from\":\"t\",\"rpc\":\"'$ANFS_RPC'\"}]'\n"), 0o755)
	tokens := filepath.Join(h, ".local/state/anfs/rpc")
	os.MkdirAll(tokens, 0o700)
	os.WriteFile(filepath.Join(tokens, "token.read"), []byte("tok\n"), 0o600)
	var env []string
	for _, kv := range e {
		switch {
		case kv == "ANFS_ANFSD_RPC=off":
		case strings.HasPrefix(kv, "PATH="):
			env = append(env, "PATH="+fakes+":"+strings.TrimPrefix(kv, "PATH="))
		default:
			env = append(env, kv)
		}
	}
	env = append(env, "ANFS_ANFSD_PODMAN=off", "ANFS_NOTIFY=off")
	dial := func() (net.Conn, error) { return nil, fmt.Errorf("unset") }
	if runtime.GOOS == "darwin" {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := l.Addr().(*net.TCPAddr).Port
		l.Close()
		env = append(env, "ANFS_ANFSD_RPC_PORT="+strconv.Itoa(port))
		dial = func() (net.Conn, error) { return net.Dial("tcp", "127.0.0.1:"+strconv.Itoa(port)) }
	} else {
		rt, err := os.MkdirTemp("/tmp", "rt")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.RemoveAll(rt) })
		env = append(env, "XDG_RUNTIME_DIR="+rt)
		dial = func() (net.Conn, error) { return net.Dial("unix", filepath.Join(rt, "anfs", "rpc.sock")) }
	}
	os.MkdirAll(filepath.Join(h, ".local/state/anfs/events"), 0o755) // watched from the start
	cmd := exec.Command(bin, "run")
	cmd.Env = env
	var stderr safeBuffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer cmd.Process.Kill()
	var c net.Conn
	deadline := time.Now().Add(10 * time.Second)
	for {
		var err error
		if c, err = dial(); err == nil && strings.Contains(stderr.String(), "rpc: the method table loaded") {
			break
		}
		if c != nil {
			c.Close()
		}
		if time.Now().After(deadline) {
			t.Fatalf("not serving: %v\n%s", err, stderr.String())
		}
		time.Sleep(100 * time.Millisecond)
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(10 * time.Second))
	fmt.Fprintln(c, `{"token":"tok"}`)
	fmt.Fprintln(c, `{"jsonrpc":"2.0","id":1,"method":"t.list"}`)
	fmt.Fprintln(c, `{"jsonrpc":"2.0","id":2,"method":"anfs.version.show"}`)
	sc := bufio.NewScanner(c)
	got := map[string]bool{}
	for i := 0; i < 2 && sc.Scan(); i++ {
		got[sc.Text()] = true
	}
	for _, w := range []string{`{"jsonrpc":"2.0","id":1,"result":[{"from":"t","rpc":"1"}]}`, `{"jsonrpc":"2.0","id":2,"result":{"cli":"read"}}`} {
		if !got[w] {
			t.Errorf("no %s in %v\n%s", w, got, stderr.String())
		}
	}
	// a source pulled reads the table again (a tool's library may have moved, which no stamp of
	// the table's shows), once the dispatcher's consumer reads the bus
	deadline = time.Now().Add(20 * time.Second)
	for !strings.Contains(stderr.String(), "consumer anfsd-dispatch: ready") {
		if time.Now().After(deadline) {
			t.Fatalf("no dispatch consumer:\n%s", stderr.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	if _, err := cloudevent.Append(filepath.Join(h, ".local/state/anfs/events"), cloudevent.New{Scope: "machine", Type: "source.pulled",
		Subject: "anfs/kernel", Actor: "shell:t", Data: map[string]string{"from": strings.Repeat("0", 40), "to": strings.Repeat("1", 40)}}); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(20 * time.Second)
	for !strings.Contains(stderr.String(), "rpc: the method table read again") {
		if time.Now().After(deadline) {
			t.Fatalf("a source pulled did not read the table again:\n%s", stderr.String())
		}
		time.Sleep(100 * time.Millisecond)
	}
	cmd.Process.Signal(syscall.SIGTERM)
	if err := cmd.Wait(); err != nil {
		t.Fatalf("exit: %v\n%s", err, stderr.String())
	}
	if !strings.Contains(stderr.String(), "rpc: listening on ") {
		t.Errorf("log:\n%s", stderr.String())
	}
}

type safeBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}
func (s *safeBuffer) String() string { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }
