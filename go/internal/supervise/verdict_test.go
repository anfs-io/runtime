package supervise

import "testing"

// the verdict line: the last one wins; the reason on the line or the next; markdown around it;
// none without one
func TestParseVerdict(t *testing.T) {
	for _, c := range []struct{ text, verdict, reason string }{
		{"The cause was X.\n\nVERDICT: fixed: a test and the fix in pcm", "fixed", "a test and the fix in pcm"},
		{"VERDICT: already-fixed - core 3f2a9c1 fixed it last week", "already-fixed", "core 3f2a9c1 fixed it last week"},
		{"**VERDICT:** `not-a-bug` — the flag is documented as off", "not-a-bug", "the flag is documented as off"},
		{"VERDICT: needs-decision\n\nTwo fixes are possible: which one?\n", "needs-decision", "Two fixes are possible: which one?"},
		{"verdict: Fixed", "fixed", ""},
		{"VERDICT: fixed\nmore\nVERDICT: needs-decision: changed my mind", "needs-decision", "changed my mind"},
		{"  > VERDICT: not-a-bug: as designed\r\n", "not-a-bug", "as designed"},
		{"My verdict is that it is fixed", "", ""},
		{"VERDICT: maybe", "", ""},
		{"", "", ""},
	} {
		v, why := ParseVerdict(c.text)
		if v != c.verdict || why != c.reason {
			t.Errorf("%q: %q %q", c.text, v, why)
		}
	}
	for reason, want := range map[string]string{
		"core 3f2a9c1 fixed it":              "3f2a9c1",
		"fixed in 3F2A9C1E0B":                "3f2a9c1e0b",
		"issue 1234567 is old, see deadbee0": "deadbee0",
		"as designed":                        "",
		"since 2026-10-24 (1234567890)":      "",
	} {
		if got := CommitOf(reason); got != want {
			t.Errorf("%q: %q", reason, got)
		}
	}
}
