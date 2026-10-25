package supervise

import (
	"regexp"
	"strings"
)

// The agent's verdict (agents/04 outcomes): the dispatch prompt asks a run to end with one line
// `VERDICT: fixed | already-fixed | not-a-bug | needs-decision` and a one-line reason (for
// already-fixed, the commit that fixed it). anfsd reads the last such line of the final answer.
const (
	VerdictFixed         = "fixed"
	VerdictAlreadyFixed  = "already-fixed"
	VerdictNotABug       = "not-a-bug"
	VerdictNeedsDecision = "needs-decision"
)

// a VERDICT line: markdown around the word and the value allowed (**VERDICT:** `fixed`)
var verdictRE = regexp.MustCompile(`(?i)^[\s>*_` + "`" + `#-]*verdict[*_` + "`" + `]*\s*:[*_` + "`" + `\s]*(fixed|already-fixed|not-a-bug|needs-decision)\b[*_` + "`" + `]*(.*)$`)

// a commit a reason may name
var shaRE = regexp.MustCompile(`\b[0-9a-f]{7,40}\b`)

// ParseVerdict is the last VERDICT line of text: the verdict (lower case) and its reason, the
// rest of the line after a separator (: - – —), or the next non-empty line when the line has
// none. "" when there is no such line.
func ParseVerdict(text string) (verdict, reason string) {
	lines := strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		m := verdictRE.FindStringSubmatch(lines[i])
		if m == nil {
			continue
		}
		verdict = strings.ToLower(m[1])
		reason = cleanReason(m[2])
		if reason == "" {
			for _, l := range lines[i+1:] {
				if t := cleanReason(l); t != "" {
					reason = t
					break
				}
			}
		}
		return verdict, reason
	}
	return "", ""
}

func cleanReason(s string) string {
	s = strings.TrimSpace(s)
	s = strings.TrimLeft(s, ":-–—*_`> \t")
	s = strings.TrimSpace(strings.TrimRight(s, "*_` \t"))
	if verdictRE.MatchString(s) {
		return ""
	}
	if r := []rune(s); len(r) > 300 {
		s = string(r[:300])
	}
	return s
}

// CommitOf is the first commit sha a reason names (already-fixed's), "" when none: 7 to 40 hex
// digits that are not all decimal digits.
func CommitOf(reason string) string {
	for _, c := range shaRE.FindAllString(strings.ToLower(reason), -1) {
		if strings.Trim(c, "0123456789") != "" {
			return c
		}
	}
	return ""
}
