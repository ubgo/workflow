// Package update asks a running flow a question and waits for its answer: "put
// this into the cart, and tell me the new total".
//
// A signal (workflow.Send) only brings a value to a run. Use this package when
// the sender needs an answer too.
//
// # How to use it
//
// The signal carries a [Request]. The flow waits for it and answers with [Reply]:
//
//	var Add = workflow.NewSignal[update.Request[Item]]("add")
//
//	req, err := workflow.Wait(ctx, "next", Add)
//	if err != nil {
//		return 0, err
//	}
//	total, err = update.Reply(ctx, req, func(ctx context.Context, it Item) (int, error) {
//		return total + it.Cents, nil
//	})
//
// The caller uses [Ask], with the engine as history.Of(eng) of package
// engine/history:
//
//	total, err := update.Ask[Item, int](ctx, history.Of(eng), cart, Add, item)
//
// The answer is a saved call of the run, with the id "reply-" and the id of the
// request. So it is worked out once, and Ask finds it by reading the history of
// the run again and again (see [Poll]) until it is there. Give ctx a deadline: a
// flow that never takes the request never answers.
//
// # What goes wrong
//
//   - [ErrReplyFailed]: the flow answered with an error.
//   - [ErrNoReply]: the run stopped or started again without an answer. It may
//     still have acted on the request.
//   - workflow.ErrDecode: the answer does not fit the type, or the store encrypts
//     its payloads, which Ask does not open. The flow did act on the request.
//   - The error of ctx: no answer in time. The request stays with the run, which
//     may still act on it.
//
// Outside a call each Ask is a new request, so one that is repeated after such an
// error may be acted on twice. Inside an action a repeated try asks the same
// request and gets its answer.
package update
