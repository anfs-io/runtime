package dsmd

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// BlobOf is git's blob id of b (git hash-object, no filters: the store's files have none).
func BlobOf(b []byte) string {
	h := sha1.New()
	fmt.Fprintf(h, "blob %d\x00", len(b))
	h.Write(b)
	return hex.EncodeToString(h.Sum(nil))
}

// git runs git -C dir args..., its stdout trimmed.
func git(ctx context.Context, env []string, dir string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...)
	cmd.Env = env
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr, cmd.Stdin = &out, &errb, nil
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("git %s: %s", strings.Join(args, " "), strings.TrimSpace(errb.String()+" "+err.Error()))
	}
	return strings.TrimRight(out.String(), "\n"), nil
}

// Fingerprint is what a snapshot was built from, as git says it now: the store's HEAD, its
// working tree's changes (git status, each changed file by its blob: never its mtime or size,
// lifeboat Q5: an edit of the same size in the same tick is a change), the counted repos' HEADs
// and branches. The reconcile compares it; a difference is a change no event told of.
func Fingerprint(ctx context.Context, env []string, store string, repos []string) (string, error) {
	h := sha1.New()
	head, err := git(ctx, env, store, "rev-parse", "-q", "--verify", "HEAD")
	if err != nil {
		head = ""
	}
	st, err := git(ctx, env, store, "-c", "core.quotepath=off", "status", "--porcelain=v1", "-uall")
	if err != nil {
		return "", err
	}
	fmt.Fprintf(h, "%s\n%s\n", head, st)
	for _, line := range strings.Split(st, "\n") {
		if len(line) < 4 {
			continue
		}
		p := line[3:]
		if _, to, ok := strings.Cut(p, " -> "); ok {
			p = to
		}
		if b, err := os.ReadFile(filepath.Join(store, p)); err == nil {
			fmt.Fprintf(h, "%s %s\n", BlobOf(b), p)
		}
	}
	for _, r := range repos {
		refs, err := git(ctx, env, r, "for-each-ref", "--format=%(objectname) %(refname)", "refs/heads")
		if err != nil {
			refs = "?"
		}
		rh, _ := git(ctx, env, r, "rev-parse", "-q", "--verify", "HEAD")
		fmt.Fprintf(h, "%s\n%s\n%s\n", r, rh, refs)
	}
	return head + ":" + hex.EncodeToString(h.Sum(nil))[:12], nil
}

// versionOf is the store's version as dsm says it (index.sh's _idx_version, dsm index --json's
// and dsm count's): source_head, then twelve of the blob id of the dirty paths, the repos' refs
// and the types, joined by newlines, a newline after (jq -r's).
func versionOf(c *Conn) (string, error) {
	rows, err := c.Rows(`SELECT
  coalesce((SELECT value FROM internal_metadata WHERE key = 'source_head'), ''),
  coalesce((SELECT value FROM internal_metadata WHERE key = 'source_dirty'), ''),
  coalesce((SELECT value FROM internal_metadata WHERE key = 'types'), ''),
  (SELECT coalesce(group_concat(default_branch_sha || ' ' || git_refs, char(10)), '') FROM (SELECT * FROM repos ORDER BY path))`)
	if err != nil {
		return "", err
	}
	if len(rows) == 0 {
		return "", errors.New("no index")
	}
	r := rows[0]
	h := BlobOf([]byte(r[1] + "\n" + r[3] + "\n" + r[2] + "\n"))
	return r[0] + ":" + h[:12], nil
}
