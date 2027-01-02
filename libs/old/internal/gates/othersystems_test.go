package gates

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

// TestTheLibraryBuildsOnSystemsWithoutFlock: unix in a build tag takes in Solaris and AIX,
// whose package syscall lacks some of what Linux and macOS have, such as Flock. filestore
// and the suites for hosts are the packages with files for some systems only.
func TestTheLibraryBuildsOnSystemsWithoutFlock(t *testing.T) {
	for _, system := range []string{"solaris/amd64", "aix/ppc64", "windows/amd64"} {
		t.Run(system, func(t *testing.T) {
			t.Parallel()
			goos, arch, _ := strings.Cut(system, "/")
			cmd := exec.Command("go", "build", "./filestore", "./journal/journaltest")
			cmd.Env = append(os.Environ(), "GOOS="+goos, "GOARCH="+arch, "CGO_ENABLED=0")
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Errorf("go build: %v\n%s", err, out)
			}
		})
	}
}
