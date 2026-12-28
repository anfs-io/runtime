package bus

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/testnats"
)

// anfs/nats's JetStream caps (nats.env: ANFS_NATS_MAX_FILE 2GiB, ANFS_NATS_MAX_MEM 64MiB) and
// anfsd's stream defaults (anfsd.env: 90d, 1GiB, 24h): a hub as shipped
const capsConf = "server_name: anfs-hub\njetstream { max_file_store: 2GiB, max_memory_store: 64MiB, domain: hub }\n"

func hubDefaults(devices int) StreamSettings {
	s := StreamSettings{MaxAge: 90 * 24 * time.Hour, MaxBytes: 1 << 30, DupWindow: 24 * time.Hour, SourceSpaces: map[string][]string{}}
	for i := 1; i <= devices; i++ {
		d := fmt.Sprintf("dev%d", i)
		s.Sources = append(s.Sources, d)
		s.SourceSpaces[d] = []string{"tkj76y3nfx"}
	}
	return s
}

// A hub at the defaults takes 2 and 50 devices: each staging stream reserves 16MiB of the 2GiB
// cap, not ANFS's 1GiB (anfs-ytxbm: at 1GiB each, the second device's join left the hub unable to
// make its streams, and its shipper stopped). Devices that are not connected are staged as well:
// JetStream reserves a stream's size when it is made, whatever it holds.
func TestHubDevicesAtDefaults(t *testing.T) {
	for _, n := range []int{0, 1, 2, 50} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			srv := testnats.StartConfig(t, capsConf)
			b := connect(t, srv, "", "")
			set := hubDefaults(n)
			if err := b.EnsureStream(ctx(t), set); err != nil {
				t.Fatalf("%d devices: %v", n, err)
			}
			if b.NeedsEnsure() {
				t.Fatal("still needs the stream")
			}
			for _, d := range set.Sources {
				st, err := b.js.Stream(ctx(t), StagingStream(d))
				if err != nil {
					t.Fatal(err)
				}
				si, _ := st.Info(ctx(t))
				if si.Config.MaxBytes != DefaultStagingMaxBytes || si.Config.MaxAge != 24*time.Hour {
					t.Fatalf("%s: max_bytes %d, max_age %v", d, si.Config.MaxBytes, si.Config.MaxAge)
				}
			}
			info, _ := b.StreamInfo(ctx(t))
			if info.Config.MaxBytes != 1<<30 || len(info.Config.Sources) != n {
				t.Fatalf("ANFS: max_bytes %d, %d sources", info.Config.MaxBytes, len(info.Config.Sources))
			}
		})
	}
}

// A hub whose staging streams were made at ANFS's size (an anfsd before anfs-ytxbm) gets them
// shrunk, which frees what they reserved: a second device then fits
func TestHubStagingShrunk(t *testing.T) {
	srv := testnats.StartConfig(t, capsConf)
	b := connect(t, srv, "", "")
	old := hubDefaults(1)
	old.StagingMaxBytes = 1 << 30
	if err := b.EnsureStream(ctx(t), old); err != nil {
		t.Fatal(err)
	}
	if err := b.EnsureStream(ctx(t), hubDefaults(2)); err != nil {
		t.Fatalf("after the upgrade, 2 devices: %v", err)
	}
	st, _ := b.js.Stream(ctx(t), StagingStream("dev1"))
	if si, _ := st.Info(ctx(t)); si.Config.MaxBytes != DefaultStagingMaxBytes {
		t.Errorf("dev1's staging stream kept %d", si.Config.MaxBytes)
	}
}

// What does not fit is said as such: the sizes and the settings that give them
func TestHubStorageError(t *testing.T) {
	srv := testnats.StartConfig(t, capsConf)
	b := connect(t, srv, "", "")
	set := hubDefaults(2)
	set.StagingMaxBytes = 1 << 30 // the old size: the second device does not fit
	err := b.EnsureStream(ctx(t), set)
	if !errors.Is(err, ErrStorage) {
		t.Fatalf("want ErrStorage, got %v", err)
	}
	for _, w := range []string{"ANFS_NATS_MAX_FILE", "ANFS_ANFSD_STAGING_MAX_BYTES", "of 1GiB", "ANFS 1GiB"} {
		if !strings.Contains(err.Error(), w) {
			t.Errorf("no %q in %v", w, err)
		}
	}
	if !b.NeedsEnsure() {
		t.Error("ensured although a stream was refused")
	}
}

// A staging stream is never bigger than ANFS
func TestStagingBytes(t *testing.T) {
	for _, c := range []struct{ max, staging, want int64 }{
		{1 << 30, 0, DefaultStagingMaxBytes}, {1 << 30, 64 << 20, 64 << 20}, {1 << 20, 0, 1 << 20}, {0, 0, DefaultStagingMaxBytes},
	} {
		if got := (StreamSettings{MaxBytes: c.max, StagingMaxBytes: c.staging}).StagingBytes(); got != c.want {
			t.Errorf("%+v: %d", c, got)
		}
	}
}
