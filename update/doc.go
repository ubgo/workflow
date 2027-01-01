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
// Encrypted payloads (codec.Encrypted) need nothing more: the engine that history.Of
// is given opens the answer with its codec.
//
// The answer is a saved call of the run, with the id "reply-" and the id of the
// request. Once it is saved it is not worked out again, unless the run is reset to before
// it. A worker that dies while it works it out makes that happen twice. Ask finds it by
// reading the history of the run again and again (see [Poll]) until it is there. Give ctx
// a deadline: a flow that never takes the request never answers.
//
// To ask a run by its key (cart is Flow.Key) start the run with workflow.KeepKey,
// as for every Send by key.
//
// The program in examples/update runs both sides on an engine.
//
// # A request that comes twice
//
// Outside a call each Ask is a new request. A customer who clicks twice, or a browser that
// sends its form again, makes an HTTP handler ask twice, and the flow acts twice. So let
// the caller make an id for the request, the page or the app and not the handler, and put
// it in the body. The flow keeps the answers it gave, by that id, and gives the first one
// again:
//
//	first, again := answered[req.Body.ID]
//	sum, err := update.Reply(ctx, req, func(ctx context.Context, it Item) (int, error) {
//		if again {
//			return first, nil
//		}
//		return total + it.Cents, nil
//	})
//	if err == nil && !again {
//		total, answered[req.Body.ID] = sum, sum
//	}
//
// The second example of [Reply] runs it. A flow that goes on
// with ContinueAsNew takes the map along in its input: the newest ones are enough.
//
// # While slow work goes on
//
// A flow takes a request only at a Wait or a Select. A Do that is tried again for an
// hour, or a Call, holds it, and every request waits that long. So start the work as
// one child with workflow.Spawn, and wait for the requests and the child together:
//
//	month, err := workflow.Spawn(ctx, "month", ChargeMonth, []Month{m})
//	for charge := ""; charge == ""; {
//		_, err := workflow.Select(ctx, "next",
//			workflow.On(Change, answer), // calls Reply
//			workflow.On(month.Done(), paid), // sets charge, or returns the child's failure
//		)
//		...
//	}
//
// The price: workflow.Compensating cannot link a refund to the work of a Spawn. Make the
// key of the refund from the id of the charge. The file busy.go of examples/update does
// both.
//
// # In a test
//
// Without an engine, workflowtest.Answers gives the flow its requests. Make them
// by hand. The ID is at most 122 bytes of letters, digits and "._-:@+=", another one for
// each request:
//
//	workflowtest.Check(t, Cart, "alice", workflowtest.Answers(Add,
//		update.Request[Item]{ID: "1", Body: Item{Cents: 4000}},
//		update.Request[Item]{ID: "2", Body: Item{Cents: 2550}}))
//
// # What goes wrong
//
//   - [ErrReplyFailed]: the flow answered with an error. It may still have acted on the
//     request.
//   - [ErrNoReply]: the run stopped or started again without an answer. It may
//     still have acted on the request.
//   - workflow.ErrDecode: the answer does not fit the type, and the flow did act on
//     the request.
//   - "nothing was sent now": the runs are encrypted, and this program has not the codec
//     or the key of its workers. Give its engine the same engine.Codec, or send a plain
//     signal and read the result in another way.
//   - The error of ctx: no answer in time. The request stays with the run, which
//     may still act on it.
//   - Any other error, such as one of the database: Ask stops at once. When the request
//     was sent by then, the run may still act on it.
//
// Outside a call each Ask is a new request, so one that is repeated after such an
// error may be acted on twice. Inside an action a repeated try asks the same
// request and gets its answer.
package update
