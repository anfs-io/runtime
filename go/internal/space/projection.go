package space

import (
	"encoding/json"
	"errors"
	"fmt"
)

// Projections (anfs-1e99h Q5, Q13): a block is read only by its package, so what anfsd needs of
// another package's block reaches it from that package's KV bucket on the bus, published by its
// owner: a projection of a file that stays the truth (space.yml, in git). The owner publishes it
// in full on a change, when the bus is installed or anfsd started (the packages' meta.projection
// commands, run by anfs bus up, restart and reload), and on request (anfs bus reload); its
// validate compares each projection with its file. anfsd reads the keys its contract names, in
// whichever bucket holds them (it names no bucket but its own), and a projection that is missing
// dispatches nothing (failing closed, as the pause).
//
// Keys are built host-ready (anfs-1e99h Q14): a projection of this host's installed spaces is the
// host's, so its key carries the host.
//
//	spaces.<host>              wsm's (wsm projection apply): {"host","published","spaces":[{"space",
//	                           "id"}]}, the spaces installed on host, published after their keys
//	space.<host>.<space id>    wsm's: {"space","id","host","published","dir","status","file",
//	                           "sections","policies"}, the space as wsm ls --json --space all has
//	                           it (every block but wsm's as sections: anfsd reads only its own),
//	                           with its rows of wsm policy ls --json (the policies merged down the
//	                           spaces)
//	routes.<host>.<space id>   agm's: {"space","id","host","published","agm":{"coordinator","routes"}}
//	                           (agm route apply), the space's agm block as the file has it but
//	                           those two keys; null when the space has neither

// SpacesPrefix starts the keys of wsm's lists of the installed spaces, SpacePrefix those of each
// space.
const (
	SpacesPrefix = "spaces."
	SpacePrefix  = "space."
)

// SpacesKey is wsm's list of the spaces installed on host.
func SpacesKey(host string) string { return SpacesPrefix + host }

// SpaceKey is wsm's projection of a space installed on host.
func SpaceKey(host, id string) string { return SpacePrefix + host + "." + id }

// ErrSpacesMissing: wsm's projection of the spaces is not on the bus, or cannot be read; no space
// loads (failing closed), not even the last ones read
var ErrSpacesMissing = errors.New("wsm's projection of the spaces is not on the bus")

// WsmSpaces is the value of a SpacesKey: each space's path and id.
type WsmSpaces struct {
	Host      string `json:"host"`
	Published string `json:"published"`
	Spaces    []struct {
		Space string `json:"space"`
		ID    string `json:"id"`
	} `json:"spaces"`
}

// spaceOf is wsm's projection of space id on host: its row, and why it cannot be used ("" when it
// can)
func spaceOf(look Lookup, host, id string) (Installed, string) {
	key := SpaceKey(host, id)
	v, ok := look(key)
	if !ok {
		return Installed{}, fmt.Sprintf("wsm's projection of the space is not on the bus (%s): nothing of it loads until wsm publishes it (anfs bus reload)", key)
	}
	var r Installed
	if err := json.Unmarshal(v, &r); err != nil {
		return Installed{}, fmt.Sprintf("wsm's projection %s cannot be read: %v (anfs bus reload)", key, err)
	}
	if r.ID == nil || *r.ID != id {
		return Installed{}, fmt.Sprintf("wsm's projection %s is of another space (anfs bus reload)", key)
	}
	return r, ""
}

// spacesOf is wsm's list of host's spaces (look: the bus), or an ErrSpacesMissing saying why
func spacesOf(look Lookup, host string) (*WsmSpaces, error) {
	key := SpacesKey(host)
	if look == nil {
		return nil, fmt.Errorf("%w (%s): the bus's state is not read", ErrSpacesMissing, key)
	}
	v, ok := look(key)
	if !ok {
		return nil, fmt.Errorf("%w (%s): no space loads until wsm publishes it (anfs bus reload)", ErrSpacesMissing, key)
	}
	var p WsmSpaces
	if err := json.Unmarshal(v, &p); err != nil {
		return nil, fmt.Errorf("%w (%s cannot be read: %v; anfs bus reload)", ErrSpacesMissing, key, err)
	}
	if p.Host != host {
		return nil, fmt.Errorf("%w (%s is of host %q, not %s; anfs bus reload)", ErrSpacesMissing, key, p.Host, host)
	}
	return &p, nil
}

// RoutesPrefix starts every key of agm's projection of the spaces' routes.
const RoutesPrefix = "routes."

// RoutesKey is agm's projection of a space's coordinator and routes on host.
func RoutesKey(host, id string) string { return RoutesPrefix + host + "." + id }

// StatusMissing is a space's routes when agm's projection of them is not on the bus: none loads.
const StatusMissing = "missing"

// Lookup is the bus's current value of a key (any owner's bucket): ok false when no bucket has it.
type Lookup func(key string) (value []byte, ok bool)

// AgmProjection is the value of a RoutesKey.
type AgmProjection struct {
	Space     string          `json:"space"`
	ID        string          `json:"id"`
	Host      string          `json:"host"`
	Published string          `json:"published"`
	Agm       json.RawMessage `json:"agm"`
}

// agmBlock is agm's projection of space id on host: its agm block (nil: none), and why it cannot
// be used ("" when it can)
func agmBlock(look Lookup, host, id string) (json.RawMessage, string) {
	key := RoutesKey(host, id)
	if look == nil {
		return nil, "the bus's state is not read (" + key + ")"
	}
	v, ok := look(key)
	if !ok {
		return nil, fmt.Sprintf("agm's projection of the space is not on the bus (%s): none of its routes dispatches until agm publishes it (anfs bus reload)", key)
	}
	var p AgmProjection
	if err := json.Unmarshal(v, &p); err != nil {
		return nil, fmt.Sprintf("agm's projection %s cannot be read: %v (anfs bus reload)", key, err)
	}
	if p.ID != id {
		return nil, fmt.Sprintf("agm's projection %s is of space %q, not %s (anfs bus reload)", key, p.ID, id)
	}
	if len(p.Agm) == 0 || string(p.Agm) == "null" {
		return nil, ""
	}
	return p.Agm, ""
}
