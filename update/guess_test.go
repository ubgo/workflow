package update_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/update"
)

// idHost keeps the delivery id of the question and delivers nothing.
type idHost struct {
	*host
	id string
}

// Export shows a target that waits for its first question.
func (h *idHost) Export(context.Context, workflow.RunRef) (journal.View, error) {
	return journal.View{Run: "r_target", Flow: "target", Status: journal.RunWaiting, Generation: 1, Attempt: 1, Input: []byte("1")}, nil
}

var errNoDelivery = errors.New("not delivered")

func (h *idHost) Deliver(_ context.Context, _ workflow.RunRef, d workflow.Delivery) error {
	h.id = d.ID
	return errNoDelivery
}

// The delivery id of a question asked inside a call is readable in the store. With an
// encrypting codec nobody who reads it, and has no key, may test a guess of the question.
func TestAQuestionCannotBeGuessedFromItsDeliveryID(t *testing.T) {
	key := func(id string, b byte) []codec.Key { return []codec.Key{{ID: id, Secret: bytes.Repeat([]byte{b}, 32)}} }
	enc, err := codec.Encrypted(codec.JSON(), codec.Keys{Seal: key("s1", 1), Hash: key("h1", 2)})
	if err != nil {
		t.Fatal(err)
	}
	type question struct{ Email string }
	sig := workflow.NewSignal[update.Request[question]]("ask")
	to := workflow.RunRef{Flow: "target", ID: "r_target"}
	asked := func(store journal.InlineStore) (id, callKey string) { // what a question about maria leaves in the store
		h := &idHost{host: newHost()}
		fl := workflow.Define("asker", func(ctx workflow.Ctx, _ int) (int, error) {
			return workflow.Run(ctx, "ask", func(ctx context.Context) (int, error) {
				callKey, _ = workflow.CallKey(ctx)
				return update.Ask[question, int](ctx, h, to, sig, question{Email: "maria@example.com"})
			})
		})
		_, err := workflow.RunInline(t.Context(), fl, 1, workflow.Store(store))
		if err == nil || callKey == "" || h.id == "" { // the run saves the error as text, so it is not errNoDelivery any more
			t.Fatalf("setting: call key %q, delivery id %q, error %v", callKey, h.id, err)
		}
		return h.id, callKey
	}
	guess := func(id, callKey, email string) bool { // with nothing but what is readable in the store
		body, _ := json.Marshal(question{Email: email})
		sum := sha256.Sum256([]byte(strings.Join([]string{callKey, to.Flow, string(to.ID), "", sig.Name(), string(body)}, "\x00")))
		return strings.HasSuffix(id, hex.EncodeToString(sum[:16]))
	}
	// Without encryption the question can be read anyway, and the hash of the readable parts
	// is the id: so a guess is tried in the right way.
	id, callKey := asked(journal.NewMemoryJournal())
	if !guess(id, callKey, "maria@example.com") || guess(id, callKey, "bob@example.com") {
		t.Fatalf("setting: the delivery id %s of a readable question does not tell a right guess from a wrong one", id)
	}
	id, callKey = asked(journal.WithCodec(journal.NewMemoryJournal(), enc))
	if guess(id, callKey, "maria@example.com") {
		t.Errorf("the delivery id %s confirms the guess of an encrypted question", id)
	}
}
