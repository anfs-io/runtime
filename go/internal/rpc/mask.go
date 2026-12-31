package rpc

import (
	"fmt"
	"sort"
	"strings"
)

// A call's secrets as anfs rpc keeps them in (the kernel's _rpc_command and _rpc_scrub, report
// 5fb2155f): everything of a call that leaves the server, its command line in an error (a
// failure's, a timeout's) and the tool's stderr (data.stderr, the message, next, a streaming
// call's stderr lines), shows the value of an option declared --sensitive as <sensitive>. Which
// options are the tool's declaration (x-anfs-sensitive in rpc.discover), never a name guessed.

// sensitiveWord is what a masked value shows
const sensitiveWord = "<sensitive>"

// maskArgv is argv as the tool's log records it (cli.sh's _cli_log_argv, what `<tool> __mask`
// answers): the value of each option in sensitive (--auth X, --auth=X) <sensitive>, wherever it
// is, whichever command; and the values it masked
func maskArgv(argv []string, sensitive map[string]bool) (shown, values []string) {
	if len(sensitive) == 0 {
		return argv, nil
	}
	shown = make([]string, 0, len(argv))
	next := false
	for _, a := range argv {
		if next {
			shown, values, next = append(shown, sensitiveWord), append(values, a), false
			continue
		}
		if opt, v, ok := strings.Cut(a, "="); ok && strings.HasPrefix(a, "--") && sensitive[opt] {
			shown, values = append(shown, opt+"="+sensitiveWord), append(values, v)
			continue
		}
		next = sensitive[a]
		shown = append(shown, a)
	}
	return shown, values
}

// scrubber replaces a call's secrets in text: each value's forms in output (mask.sh's, without
// base64: as given, URL-encoded upper and lower case, a space as +), a line of it at a time, each
// line of 8 characters or more (a shorter one would replace common text), the longest first
type scrubber struct{ find []string }

func newScrubber(values []string) *scrubber {
	seen := map[string]bool{}
	var find []string
	for _, v := range values {
		for _, line := range strings.Split(v, "\n") {
			if len(line) < 8 {
				continue
			}
			for _, f := range maskForms(line) {
				if !seen[f] {
					seen[f] = true
					find = append(find, f)
				}
			}
		}
	}
	if len(find) == 0 {
		return nil
	}
	sort.SliceStable(find, func(i, j int) bool { return len(find[i]) > len(find[j]) })
	return &scrubber{find: find}
}

// maskForms is the shapes one line of a secret takes in output (mask.sh's _anfs_mask_forms)
func maskForms(s string) []string {
	var up, low strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '.', c == '_', c == '~', c == '-':
			up.WriteByte(c)
			low.WriteByte(c)
		default:
			fmt.Fprintf(&up, "%%%02X", c)
			fmt.Fprintf(&low, "%%%02x", c)
		}
	}
	forms := []string{s}
	if u := up.String(); u != s {
		forms = append(forms, u)
		if l := low.String(); l != u {
			forms = append(forms, l)
		}
		if strings.Contains(s, " ") {
			forms = append(forms, strings.ReplaceAll(u, "%20", "+"))
		}
	}
	return forms
}

// text is b with every form <sensitive>; b itself when there is nothing to mask
func (s *scrubber) text(b []byte) []byte {
	if s == nil || len(b) == 0 {
		return b
	}
	t := string(b)
	for _, f := range s.find {
		t = strings.ReplaceAll(t, f, sensitiveWord)
	}
	return []byte(t)
}
