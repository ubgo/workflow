package gates

import (
	"bytes"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// v0.2 lives on its branch, release/v0.2, and at its tags. A copy of it, or a
// text that points into one, does not come back here. The changelog tells of
// the time when there was a copy, and .lore/ keeps the notes of that time.
func TestNoCopyOfTheOldVersion(t *testing.T) {
	out, err := exec.Command("git", "ls-files", "-z").Output()
	if err != nil {
		t.Fatal(err)
	}
	folder := "legacy" + "/"
	read := 0
	for _, name := range strings.Split(strings.TrimRight(string(out), "\x00"), "\x00") {
		if name == "CHANGELOG.md" || strings.HasPrefix(name, ".lore/") {
			continue
		}
		if strings.Contains("/"+strings.ToLower(name)+"/", "/"+folder) {
			t.Errorf("%s: v0.2 lives on the branch release/v0.2", name)
			continue
		}
		b, err := os.ReadFile(name)
		if os.IsNotExist(err) {
			continue // deleted, not committed yet
		}
		if err != nil {
			t.Fatal(err)
		}
		read++
		if i := bytes.Index(b, []byte(folder)); i >= 0 {
			t.Errorf("%s:%d points into a copy of v0.2: name the branch release/v0.2", name, bytes.Count(b[:i], []byte("\n"))+1)
		}
	}
	if read < 100 {
		t.Errorf("read %d files: git listed the wrong folder", read)
	}
}
