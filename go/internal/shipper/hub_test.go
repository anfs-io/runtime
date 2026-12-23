package shipper

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/bus"
	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/spool"
	"github.com/anfs-io/runtime/go/internal/testnats"
)

// anfs/nats's JetStream caps (ANFS_NATS_MAX_FILE 2GiB, ANFS_NATS_MAX_MEM 64MiB)
const caps = "max_file_store: 2GiB, max_memory_store: 64MiB"

// host is one anfsd: its spool, its bus, its shipper at anfsd's defaults (90d, 1GiB, 24h)
type host struct {
	events string
	bus    *bus.Bus
	sh     *Shipper
}

func newHost(t *testing.T, srv *testnats.Server, sources []string, spaces map[string][]string) *host {
	t.Helper()
	h := &host{events: t.TempDir()}
	sp, err := spool.Open(h.events, t.TempDir(), t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	b, err := bus.Connect(bus.Options{URL: srv.URL(), ReconnectDelay: fast}, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	h.bus = b
	h.sh = &Shipper{Spool: sp, Bus: b, Rate: 10000, Burst: 10000, Window: 256, Logf: t.Logf, Backoff: fast,
		Stream: bus.StreamSettings{MaxAge: 90 * 24 * time.Hour, MaxBytes: 1 << 30, DupWindow: 24 * time.Hour,
			Sources: sources, SourceSpaces: spaces}}
	return h
}

func (h *host) emit(t *testing.T, name, scope string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := cloudevent.Append(h.events, cloudevent.New{Scope: scope, Type: "report.created",
			Subject: fmt.Sprintf("%s-%d", name, i), Actor: "t", Host: name}); err != nil {
			t.Fatal(err)
		}
	}
}

func (h *host) drain(t *testing.T) int {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := h.bus.WaitConnected(c); err != nil {
		t.Fatal(err)
	}
	n, err := h.sh.Drain(c)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	return n
}

func (h *host) msgs(t *testing.T) uint64 {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	info, err := h.bus.StreamInfo(c)
	if err != nil {
		return 0
	}
	return info.State.Msgs
}

// A hub at the defaults with 2 and then 50 devices joined (anfs-ytxbm): the two connected ones
// sourced into its ANFS, every device staged, and its shipper still sending its own events. Before
// anfs-ytxbm the second device's staging stream did not fit in the 2GiB cap, and the hub's shipper
// shipped nothing (EnsureStream failed, so Drain returned before it published).
func TestHubShipsWithDevices(t *testing.T) {
	for _, n := range []int{2, 50} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			lp := testnats.FreePort(t)
			var leafUsers, sources []string
			spaces := map[string][]string{}
			for i := 1; i <= n; i++ {
				d := fmt.Sprintf("dev%d", i)
				sources = append(sources, d)
				spaces[d] = []string{space}
				leafUsers = append(leafUsers, fmt.Sprintf("{user: %q, password: %q}", d, "pw"))
			}
			hub := testnats.StartConfig(t, fmt.Sprintf("server_name: hub\njetstream { %s, domain: hub }\n"+
				"leafnodes { listen: \"127.0.0.1:%d\", authorization { users: [ %s ] } }\n", caps, lp, strings.Join(leafUsers, ", ")))
			// two devices connected (the rest joined, and asleep), each shipping into its own ANFS
			var devs []*host
			for i := 1; i <= 2; i++ {
				d := fmt.Sprintf("dev%d", i)
				srv := testnats.StartConfig(t, fmt.Sprintf("server_name: %s\njetstream { %s, domain: %s }\n"+
					"leafnodes { reconnect: 1, remotes: [ { url: \"nats-leaf://%s:pw@127.0.0.1:%d\", deny_imports: [\"anfs.>\"], deny_exports: [\"anfs.>\"] } ] }\n",
					d, caps, d, d, lp))
				devs = append(devs, newHost(t, srv, nil, nil))
			}
			eventually(t, "the devices' leaf connections", func() bool { return hub.Leaves() == 2 })

			h := newHost(t, hub, sources, spaces)
			h.emit(t, "hub", "machine", 100)
			h.emit(t, "hub", space, 100)
			if got := h.drain(t); got != 200 {
				t.Fatalf("the hub shipped %d of its 200", got)
			}
			for i, d := range devs {
				name := fmt.Sprintf("dev%d", i+1)
				d.emit(t, name, space, 50)
				d.emit(t, name, "machine", 10) // not shared: stays on the device
				if got := d.drain(t); got != 60 {
					t.Fatalf("%s shipped %d of 60", name, got)
				}
			}
			eventually(t, "both devices' shared events on the hub", func() bool { return h.msgs(t) == 300 })
			// and it goes on: more of the hub's own, while the devices are joined
			h.emit(t, "hub", space, 50)
			if got := h.drain(t); got != 50 {
				t.Fatalf("the hub shipped %d of 50 more", got)
			}
			if m := h.msgs(t); m != 350 {
				t.Fatalf("the hub's ANFS: %d, want 350", m)
			}
		})
	}
}
