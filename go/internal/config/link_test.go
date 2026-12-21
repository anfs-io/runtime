package config

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestReadLinkAndHost(t *testing.T) {
	home := t.TempDir()
	p, _ := PathsFrom(func(k string) string { return map[string]string{"HOME": home}[k] })
	l, err := ReadLink(p)
	if err != nil || l.Role != "alone" || l.Domain != "" {
		t.Fatalf("no link.env: %+v %v", l, err)
	}
	os.MkdirAll(p.NatsState, 0o700)
	write := func(s string) { os.WriteFile(filepath.Join(p.NatsState, "link.env"), []byte(s), 0o600) }
	write("ANFS_NATS_ROLE=hub\nANFS_NATS_DOMAIN=mini\nANFS_NATS_SOURCES=mbp2 air\n")
	if l, err = ReadLink(p); err != nil || l.Role != "hub" || l.Domain != "mini" || len(l.Sources) != 2 || l.Sources[1] != "air" {
		t.Errorf("hub: %+v %v", l, err)
	}
	write("ANFS_NATS_ROLE=leaf\nANFS_NATS_DOMAIN=mbp2\nANFS_NATS_HUB_DOMAIN=mini\nANFS_NATS_SOURCES=x\n")
	if l, err = ReadLink(p); err != nil || l.Role != "leaf" || l.HubDomain != "mini" || l.Sources != nil {
		t.Errorf("leaf: %+v %v", l, err)
	}
	// a device's joins (dvm): the hub sources a join's spaces only; a host records its hubs' by space
	write("ANFS_NATS_ROLE=hub\nANFS_NATS_DOMAIN=sapphire\nANFS_NATS_SOURCES=bp1\nANFS_NATS_SOURCE_SPACES=third=aaaaaaaaa1,bbbbbbbbb2\nANFS_NATS_HUBS=mbp2=tkj76y3nfx\n")
	if l, err = ReadLink(p); err != nil || l.Role != "hub" || len(l.Sources) != 2 || l.Sources[1] != "third" ||
		len(l.SourceSpaces["third"]) != 2 || len(l.Hubs) != 1 || l.Hubs[0].Domain != "mbp2" || l.Hubs[0].Spaces[0] != "tkj76y3nfx" ||
		!l.Filtered("mbp2") || l.Filtered("bp1") {
		t.Errorf("hub of a join and joined to another: %+v %v", l, err)
	}
	write("ANFS_NATS_ROLE=leaf\nANFS_NATS_DOMAIN=third\nANFS_NATS_HUB_DOMAIN=sapphire\nANFS_NATS_HUBS=sapphire=aaaaaaaaa1\nANFS_NATS_SOURCE_SPACES=x=aaaaaaaaa1\n")
	if l, err = ReadLink(p); err != nil || l.Role != "leaf" || !l.Filtered("sapphire") || l.SourceSpaces != nil {
		t.Errorf("a joined leaf: %+v %v", l, err)
	}
	write("ANFS_NATS_ROLE=alone\nANFS_NATS_HOST=mini\n")
	if l, err = ReadLink(p); err != nil || l.Role != "alone" || l.Host != "mini" || l.Domain != "" {
		t.Errorf("alone with its host: %+v %v", l, err)
	}
	for _, bad := range []string{"ANFS_NATS_ROLE=star\n", "ANFS_NATS_HOST=Mini\n", "ANFS_NATS_ROLE=hub\n", "ANFS_NATS_ROLE=leaf\nANFS_NATS_DOMAIN=mbp2\n",
		"ANFS_NATS_ROLE=hub\nANFS_NATS_DOMAIN=mini\nANFS_NATS_SOURCES=MBP2\n",
		"ANFS_NATS_ROLE=hub\nANFS_NATS_DOMAIN=mini\nANFS_NATS_SOURCE_SPACES=third\n",
		"ANFS_NATS_ROLE=hub\nANFS_NATS_DOMAIN=mini\nANFS_NATS_SOURCE_SPACES=third=cnfs\n",
		"ANFS_NATS_ROLE=leaf\nANFS_NATS_DOMAIN=t\nANFS_NATS_HUB_DOMAIN=s\nANFS_NATS_HUBS=s=aaaaaaaaa1 s=bbbbbbbbb2\n"} {
		write(bad)
		if _, err := ReadLink(p); err == nil {
			t.Errorf("%q: no error", bad)
		}
	}

	osh := func() (string, error) { return "Roberts-Mac.local", nil }
	env := map[string]string{}
	get := func(k string) string { return env[k] }
	if h := Host(get, Link{}, osh); h != "roberts-mac" {
		t.Errorf("the OS's: %q", h)
	}
	if h := Host(get, Link{Role: "leaf", Domain: "mbp2"}, osh); h != "mbp2" {
		t.Errorf("link.env's: %q", h)
	}
	if h := Host(get, Link{Role: "alone", Host: "mini"}, osh); h != "mini" {
		t.Errorf("link.env's host: %q", h)
	}
	env["ANFS_HOST"] = "Studio"
	if h := Host(get, Link{Role: "leaf", Domain: "mbp2"}, osh); h != "studio" {
		t.Errorf("ANFS_HOST: %q", h)
	}
	if h := Host(func(string) string { return "" }, Link{}, func() (string, error) { return "", errors.New("no") }); h != "" {
		t.Errorf("none: %q", h)
	}
}
