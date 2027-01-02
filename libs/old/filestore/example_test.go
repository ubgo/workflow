package filestore_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/filestore"
)

var approved = workflow.NewSignal[bool]("approved")

// deploy builds a version and waits until a person says yes. A second build of a
// version does no harm, so it is a Run. The release itself would be a Do, whose
// action sends workflow.CallKey.
var deploy = workflow.Define("deploy", func(ctx workflow.Ctx, version string) (string, error) {
	image, err := workflow.Run(ctx, "build", func(context.Context) (string, error) {
		fmt.Println("building", version)
		return "shop:" + version, nil
	})
	if err != nil {
		return "", err
	}
	yes, err := workflow.Wait(ctx, "approval", approved)
	if err != nil {
		return "", err
	}
	if !yes {
		return "", errors.New("not approved")
	}
	return "released " + image, nil
}, workflow.Accepts(approved))

// The first program builds and stops at the question. The second one, later,
// has the answer: it goes on, and does not build again.
func ExampleDir() {
	dir, err := os.MkdirTemp("", "runs")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)
	ctx := context.Background()

	_, err = workflow.RunInline(ctx, deploy, "v2", workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("deploy-42"))
	fmt.Println("waiting:", errors.Is(err, workflow.ErrWaiting))

	sayYes := workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) {
		return []byte("true"), nil
	})
	out, err := workflow.RunInline(ctx, deploy, "v2", workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("deploy-42"), sayYes)
	fmt.Println(out, err)
	// Output:
	// building v2
	// waiting: true
	// released shop:v2 <nil>
}

// A tool lists the runs in its folder, and says where each one stands.
func ExampleStore_Runs() {
	dir, err := os.MkdirTemp("", "runs")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)
	ctx, store := context.Background(), filestore.Dir(dir)

	hello := workflow.Define("hello", func(ctx workflow.Ctx, name string) (string, error) {
		return "hello " + name, nil
	})
	for _, name := range []string{"bob", "alice"} {
		if _, err := workflow.RunInline(ctx, hello, name, workflow.Store(store), workflow.RunIDOf(workflow.RunID("hello-"+name))); err != nil {
			log.Fatal(err)
		}
	}

	ids, err := store.Runs(ctx)
	var damaged *filestore.DamagedError
	if errors.As(err, &damaged) {
		fmt.Println("cannot read", damaged.Folders)
	} else if err != nil {
		log.Fatal(err)
	}
	for _, id := range ids {
		run, err := store.View(ctx, id)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(id, run.Status)
	}
	// Output:
	// hello-alice done
	// hello-bob done
}
