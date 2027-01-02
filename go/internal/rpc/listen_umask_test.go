package rpc

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// A unix socket's listen leaves the process's umask alone: a child started meanwhile (anfsd's
// method table, anfs __rpctable, at the same start) got 0177, and its tools' new directories were
// 0600, unusable: the table loaded no method (tspkdu43yn). Children run while sockets open; none
// may see another umask than the test's own.
func TestUnixListenKeepsUmask(t *testing.T) {
	want, err := exec.Command("/bin/sh", "-c", "umask").Output()
	if err != nil {
		t.Skip("no /bin/sh:", err)
	}
	dir := shortTemp(t)
	stop := make(chan struct{})
	var seen []string
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			out, err := exec.Command("/bin/sh", "-c", "umask").Output()
			if err == nil && strings.TrimSpace(string(out)) != strings.TrimSpace(string(want)) {
				seen = append(seen, strings.TrimSpace(string(out)))
			}
		}
	}()
	for i := 0; i < 300; i++ {
		path := filepath.Join(dir, "s.sock")
		l, err := listenOnce(Place{Network: "unix", Addr: path, Grant: "read"})
		if err != nil {
			close(stop)
			wg.Wait()
			t.Fatal(err)
		}
		if fi, err := os.Stat(path); err != nil || fi.Mode().Perm() != 0o600 {
			t.Errorf("socket mode %v (%v)", fi.Mode().Perm(), err)
		}
		l.Close()
	}
	close(stop)
	wg.Wait()
	if len(seen) > 0 {
		t.Errorf("a child started during a listen had umask %v, not %s", seen, strings.TrimSpace(string(want)))
	}
}
