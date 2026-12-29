package dsmd

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

// ReadScope is dsmd's scope from the host's machine.yml (dsmd: {scope: host|organisation|space});
// the default organisation (contract 6, lifeboat Q3).
func ReadScope(path string) (Scope, error) {
	sc := Scope{Kind: "organisation", Where: "default"}
	b, err := os.ReadFile(path)
	if err != nil {
		return sc, nil
	}
	var m struct {
		Dsmd struct {
			Scope string `yaml:"scope"`
		} `yaml:"dsmd"`
	}
	if err := yaml.Unmarshal(b, &m); err != nil {
		return sc, fmt.Errorf("%s: %w", path, err)
	}
	if m.Dsmd.Scope == "" {
		return sc, nil
	}
	switch m.Dsmd.Scope {
	case "host", "organisation", "space":
	default:
		return sc, fmt.Errorf("%s: dsmd.scope %q: host, organisation or space", path, m.Dsmd.Scope)
	}
	return Scope{Kind: m.Dsmd.Scope, Where: path}, nil
}

// MachineYML is the host's machine.yml.
func MachineYML(getenv func(string) string) string {
	c := getenv("ANFS_CONFIG_HOME")
	if c == "" {
		base := getenv("XDG_CONFIG_HOME")
		if base == "" {
			home := getenv("HOME")
			if home == "" {
				home, _ = os.UserHomeDir()
			}
			base = filepath.Join(home, ".config")
		}
		c = filepath.Join(base, "anfs")
	}
	return filepath.Join(c, "machine.yml")
}

// Client is one kept connection to dsmd's socket.
type Client struct {
	c  net.Conn
	rd *bufio.Reader
	n  int
}

// Dial connects to dsmd's socket; it fails in well under a millisecond when no dsmd answers.
func Dial(path string) (*Client, error) {
	c, err := net.DialTimeout("unix", path, time.Second)
	if err != nil {
		return nil, err
	}
	return &Client{c: c, rd: bufio.NewReaderSize(c, 1<<20)}, nil
}

func (c *Client) Close() error { return c.c.Close() }

// Call sends one request and waits for its answer: the raw result, or the error answered.
func (c *Client) Call(method string, params any) (json.RawMessage, error) {
	c.n++
	req, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": c.n, "method": method, "params": params})
	if err != nil {
		return nil, err
	}
	if _, err := c.c.Write(append(req, '\n')); err != nil {
		return nil, err
	}
	for {
		line, err := c.rd.ReadBytes('\n')
		if err != nil {
			return nil, fmt.Errorf("dsmd: the connection closed: %w", err)
		}
		var resp struct {
			ID     int             `json:"id"`
			Result json.RawMessage `json:"result"`
			Error  *RPCError       `json:"error"`
		}
		if err := json.Unmarshal(line, &resp); err != nil {
			return nil, err
		}
		if resp.ID != c.n {
			continue
		}
		if resp.Error != nil {
			return nil, resp.Error
		}
		return resp.Result, nil
	}
}

// ParseParams is the CLI's params: a JSON object, or key=value words (a value that parses as JSON
// is that value, else a string).
func ParseParams(args []string) (json.RawMessage, error) {
	if len(args) == 1 && strings.HasPrefix(strings.TrimSpace(args[0]), "{") {
		return json.RawMessage(args[0]), nil
	}
	m := map[string]json.RawMessage{}
	for _, a := range args {
		k, v, ok := strings.Cut(a, "=")
		if !ok {
			return nil, fmt.Errorf("%s: key=value, or one JSON object", a)
		}
		if json.Valid([]byte(v)) && v != "" {
			m[k] = json.RawMessage(v)
		} else {
			b, _ := json.Marshal(v)
			m[k] = b
		}
	}
	return json.Marshal(m)
}
