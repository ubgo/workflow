package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	_ "modernc.org/sqlite"

	"github.com/ubgo/workflow/engine"
)

const usage = `seedbank serve                          the web server and the workers
seedbank show lot|offer|sale NAME       what it did, what stands, what was given back
seedbank mend lot|offer|sale NAME [--yes]   how a failed one is mended; --yes does it
seedbank undo NAME                      take a whole sale back, and free its name
seedbank decide LOT again|waive|throw-out   answer a fee that was refused three times
                                        (a new account is read from standard input)
seedbank keygen                         three new secrets, for the environment
seedbank demo [years|crowd]             some months of a seed bank, in a few seconds

SEEDBANK_DIR is the folder of its files, SEEDBANK_ADDR where serve listens.`

func main() {
	if err := command(context.Background(), os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "seedbank:", err)
		os.Exit(1)
	}
}

func command(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("no command\n" + usage)
	}
	switch args[0] {
	case "keygen":
		k := newKeys()
		fmt.Printf("export SEEDBANK_SEAL_KEY=%s\nexport SEEDBANK_HASH_KEY=%s\nexport SEEDBANK_COLUMN_KEY=%s\n",
			hex.EncodeToString(k.Seal), hex.EncodeToString(k.Hash), hex.EncodeToString(k.Column))
		return nil
	case "demo":
		ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
		defer cancel()
		switch strings.Join(args[1:], " ") {
		case "":
			return demo(ctx, os.Stdout)
		case "years":
			return demoYears(ctx, os.Stdout)
		case "crowd":
			return demoCrowd(ctx, os.Stdout)
		}
		return errors.New(usage)
	}
	keys, err := keysFromEnv()
	if err != nil {
		return err
	}
	cfg := Config{Dir: cmpOr(os.Getenv("SEEDBANK_DIR"), "data"), Keys: keys}
	if args[0] == "serve" {
		return serve(ctx, cfg)
	}

	a, err := openApp(ctx, cfg, engine.StartOnly())
	if err != nil {
		return err
	}
	defer a.close()
	yes := slices.Contains(args, "--yes")
	in := bufio.NewReader(os.Stdin)
	switch {
	case args[0] == "show" && len(args) == 3:
		return a.show(ctx, os.Stdout, args[1], args[2])
	case args[0] == "mend" && len(args) >= 3:
		return a.mend(ctx, os.Stdout, args[1], args[2], yes)
	case args[0] == "undo" && len(args) == 2:
		return a.undoSale(ctx, os.Stdout, args[1], func(q string) bool {
			fmt.Print(q, " [yes/no] ")
			line, _ := in.ReadString('\n')
			return strings.TrimSpace(line) == "yes"
		})
	case args[0] == "decide" && len(args) == 3:
		d := Decision{Do: args[2]}
		if !slices.Contains([]string{decideAgain, decideWaive, decideThrow}, d.Do) {
			return errors.New(usage)
		}
		if d.Do == decideAgain {
			fmt.Print("another account, or an empty line for the same one: ")
			line, _ := in.ReadString('\n')
			d.Account = strings.TrimSpace(line)
		}
		return a.decide(ctx, args[1], d)
	}
	return errors.New(usage)
}

func cmpOr(s, other string) string {
	if s == "" {
		return other
	}
	return s
}

// serve runs the web server and the workers until the program is told to stop. Then it takes
// no new work and gives what runs 20 seconds to end.
func serve(ctx context.Context, cfg Config) error {
	a, err := openApp(ctx, cfg)
	if err != nil {
		return err
	}
	defer a.close()
	workers, err := a.workers()
	if err != nil {
		return err
	}
	told, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	ended := make(chan error, len(workers)+1)
	for _, w := range workers {
		go func() { ended <- w.Start(ctx) }()
	}
	srv := &http.Server{Addr: cmpOr(os.Getenv("SEEDBANK_ADDR"), "127.0.0.1:8087"), Handler: a.handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			ended <- err
		}
	}()
	slog.Info("seedbank is open", slog.String("address", srv.Addr))
	var first error
	running := len(workers)
	select {
	case first = <-ended: // something could not start
		running = 0
	case <-told.Done():
	}
	limit, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	errs := []error{first, srv.Shutdown(limit)}
	for _, w := range workers {
		errs = append(errs, w.Drain(limit))
	}
	for range running {
		errs = append(errs, <-ended)
	}
	return errors.Join(errs...)
}
