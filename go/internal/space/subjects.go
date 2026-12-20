package space

import (
	"sort"
	"strings"
)

// Subjects is a consumer's filter subjects from the ones its rules need: sorted, one covered by
// another left out, and anfs.> when two still overlap (NATS refuses overlapping filters). The
// dispatcher's and the notify sink's.
func Subjects(all []string) []string {
	all = append([]string(nil), all...)
	sort.Strings(all)
	var kept []string
	for i, a := range all {
		covered := false
		for j, b := range all {
			if i != j && covers(b, a) && (!covers(a, b) || j < i) {
				covered = true
				break
			}
		}
		if !covered {
			kept = append(kept, a)
		}
	}
	for i := range kept {
		for j := i + 1; j < len(kept); j++ {
			if collide(kept[i], kept[j]) {
				return []string{"anfs.>"}
			}
		}
	}
	return kept
}

// covers: every subject b matches, a matches too
func covers(a, b string) bool {
	at, bt := strings.Split(a, "."), strings.Split(b, ".")
	for i, t := range at {
		if t == ">" {
			return i < len(bt)
		}
		if i >= len(bt) {
			return false
		}
		switch {
		case bt[i] == ">":
			return false
		case t == "*":
		case t != bt[i] || bt[i] == "*":
			return false
		}
	}
	return len(at) == len(bt)
}

// collide: some subject matches both
func collide(a, b string) bool {
	at, bt := strings.Split(a, "."), strings.Split(b, ".")
	for i := 0; i < len(at) && i < len(bt); i++ {
		if at[i] == ">" || bt[i] == ">" {
			return true
		}
		if at[i] != "*" && bt[i] != "*" && at[i] != bt[i] {
			return false
		}
	}
	return len(at) == len(bt)
}
