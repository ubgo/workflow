package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// printEnv prints what a reader needs to judge the numbers: the machine, the
// database server and the versions.
func printEnv(ctx context.Context, out *report, pgs *pgServer) {
	out.println("- date:", time.Now().UTC().Format(time.RFC3339))
	out.printf("- machine: %s, %d CPUs, GOMAXPROCS %d, %s of memory\n",
		field("/proc/cpuinfo", "model name", runtime.GOARCH), runtime.NumCPU(), runtime.GOMAXPROCS(0), ram())
	out.printf("- OS: %s, %s, %s/%s\n",
		strings.Trim(field("/etc/os-release", "PRETTY_NAME", runtime.GOOS), `"`), kernel(), runtime.GOOS, runtime.GOARCH)
	out.println("- load (1, 5, 15 min):", loadLine())
	out.println("- Go:", runtime.Version())
	if bi, ok := debug.ReadBuildInfo(); ok {
		var rev, dirty string
		for _, s := range bi.Settings {
			switch {
			case s.Key == "vcs.revision":
				rev = s.Value
			case s.Key == "vcs.modified" && s.Value == "true":
				dirty = " with local changes"
			}
		}
		if rev != "" {
			out.printf("- github.com/ubgo/workflow: commit %.12s%s\n", rev, dirty)
		}
		for _, d := range bi.Deps {
			for _, want := range []string{"github.com/riverqueue/river", "github.com/jackc/pgx/v5", "modernc.org/sqlite", "github.com/ubgo/sqlb"} {
				if d.Path == want || strings.HasPrefix(d.Path, want+"/") {
					out.printf("- %s: %s\n", d.Path, d.Version)
				}
			}
		}
	}
	if pgs.admin == "" {
		return
	}
	s, err := pgs.settings(ctx)
	if err != nil {
		out.println("- Postgres: could not be read")
		return
	}
	out.println("- Postgres:", s)
}

// field is the first value of a "name: value" or "name=value" line of a file.
func field(path, name, otherwise string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return otherwise
	}
	for l := range strings.Lines(string(b)) {
		i := strings.IndexAny(l, ":=")
		if i > 0 && strings.TrimSpace(l[:i]) == name {
			return strings.TrimSpace(l[i+1:])
		}
	}
	return otherwise
}

func ram() string {
	kb, err := strconv.ParseFloat(strings.TrimSuffix(field("/proc/meminfo", "MemTotal", ""), " kB"), 64)
	if err != nil {
		return "unknown amount"
	}
	return fmt.Sprintf("%.0f GiB", kb/(1<<20))
}

func kernel() string {
	b, err := os.ReadFile("/proc/sys/kernel/osrelease")
	if err != nil {
		return "unknown kernel"
	}
	return "kernel " + strings.TrimSpace(string(b))
}

// loadAverage is the 1-minute load average, -1 when it cannot be read.
func loadAverage() float64 {
	f := strings.Fields(loadLine())
	if len(f) == 0 {
		return -1
	}
	v, err := strconv.ParseFloat(f[0], 64)
	if err != nil {
		return -1
	}
	return v
}

func loadLine() string {
	b, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return ""
	}
	f := strings.Fields(string(b))
	if len(f) < 3 {
		return ""
	}
	return strings.Join(f[:3], " ")
}

// loads is the load at the start of a measurement and now.
func loads(start float64) cell { return txt(fmt.Sprintf("%.0f / %.0f", start, loadAverage())) }

// ownCPU is the CPU time this process has used, user and system.
func ownCPU() (time.Duration, error) {
	var u syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &u); err != nil {
		return 0, err
	}
	return time.Duration(u.Utime.Nano() + u.Stime.Nano()), nil
}

// cpuTick is the unit of the times in /proc/<pid>/stat: Linux reports them
// in hundredths of a second whatever its own timer is.
const cpuTick = 10 * time.Millisecond

// cpu is the CPU time the whole Postgres server has used: its main process,
// with the sessions that ended, and every process that runs now. It reads
// /proc through the server itself, so it works over any connection and in a
// container, and needs a superuser and Linux. Other databases of a shared
// server are counted too.
func (p *pgServer) cpu(ctx context.Context) (total time.Duration, err error) {
	db, err := sql.Open("pgx", p.admin)
	if err != nil {
		return 0, errors.New("open the admin database failed")
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	stat := func(pid, name string) string { return "pg_read_file('/proc/' || " + pid + " || '/" + name + "', true)" }
	// The parent of this session's process is the server's main process.
	q := "WITH main AS (SELECT split_part(split_part(" + stat("pg_backend_pid()", "stat") + ", ') ', 2), ' ', 2) AS pid) " +
		"SELECT true, " + stat("pid", "stat") + " FROM main " +
		"UNION ALL SELECT false, " + stat("pid", "stat") + " FROM pg_stat_activity WHERE pid IS NOT NULL"
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			head bool
			line sql.NullString
		)
		if err := rows.Scan(&head, &line); err != nil {
			return 0, err
		}
		if !line.Valid { // the session ended since: the main process counts it
			continue
		}
		t, err := statCPU(line.String, head)
		if err != nil {
			return 0, err
		}
		total += t
	}
	return total, rows.Err()
}

// statCPU is the CPU time of one /proc/<pid>/stat line, with that of the
// children the process has waited for when ended is set.
func statCPU(line string, ended bool) (time.Duration, error) {
	_, rest, ok := strings.Cut(line, ") ") // the name before it may hold spaces
	f := strings.Fields(rest)
	if !ok || len(f) < 15 {
		return 0, errors.New("a /proc stat line does not parse")
	}
	of := f[11:13] // utime, stime
	if ended {
		of = f[11:15] // and cutime, cstime
	}
	var sum time.Duration
	for _, s := range of {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return 0, errors.New("a /proc stat line does not parse")
		}
		sum += time.Duration(n) * cpuTick
	}
	return sum, nil
}
