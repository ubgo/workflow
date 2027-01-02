package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"

	"github.com/ubgo/workflow"
)

// question is the number of the open question that a flow published with Progress.
func question(progress []byte, name string) int {
	var m map[string]int
	if json.Unmarshal(progress, &m) != nil {
		return 0
	}
	return m[name]
}

var idForm = regexp.MustCompile(`^[A-Za-z0-9_-]{1,60}$`)

// checkID keeps personal data out of run keys, which are saved as readable text: an id is a
// number or a short word, never an email address.
func checkID(ids ...string) error {
	for _, id := range ids {
		if !idForm.MatchString(id) {
			return badRequest{"an id is 1 to 60 letters, digits, - and _"}
		}
	}
	return nil
}

type badRequest struct{ why string }

func (b badRequest) Error() string { return b.why }

// handler is the web server of farms, buyers, the post and the bank. Who may call what is
// the work of the proxy before it.
func (a *App) handler() http.Handler {
	mux := http.NewServeMux()
	on := func(pattern string, fn func(r *http.Request) (int, any, error)) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			r.Body = http.MaxBytesReader(w, r.Body, 1<<16)
			code, out, err := fn(r)
			if err != nil {
				code, out = a.failure(r.Context(), err)
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(out)
		})
	}
	on("POST /offers", a.postOffer)
	on("POST /offers/{farm}/{id}/account", a.postAccount)
	on("POST /offers/{farm}/{id}/replacement", a.postReplacement)
	on("GET /offers/{farm}/{id}", a.getOffer)
	on("POST /parcels", a.postParcel)
	on("POST /bank", a.postBank)
	on("POST /coldroom/{run}/left", a.postLeft)
	on("POST /sales", a.postSale)
	on("GET /sales/{name}", a.getSale)
	on("POST /sales/{name}/buyers", a.postBuyer)
	on("DELETE /sales/{name}/buyers/{id}", a.deleteBuyer)
	on("POST /sales/{name}/weight", a.postWeight)
	return mux
}

// failure turns an error into an answer. Only our own short texts go out.
func (a *App) failure(ctx context.Context, err error) (int, any) {
	say := func(code int, text string) (int, any) { return code, map[string]string{"error": text} }
	var bad badRequest
	switch {
	case errors.As(err, &bad):
		return say(http.StatusBadRequest, bad.why)
	case errors.Is(err, errConflict), errors.Is(err, workflow.ErrKeyConflict):
		return say(http.StatusConflict, "this id or name was used for something else")
	case errors.Is(err, errFull):
		return say(http.StatusConflict, "every share is taken")
	case errors.Is(err, workflow.ErrRunEnded):
		return say(http.StatusConflict, "it is over")
	case errors.Is(err, sql.ErrNoRows), errors.Is(err, workflow.ErrNotFound):
		return say(http.StatusNotFound, "there is no such thing")
	case errors.Is(err, context.DeadlineExceeded):
		return say(http.StatusAccepted, "no answer yet: ask again")
	}
	a.log.ErrorContext(ctx, "web", slog.Any("error", err))
	return say(http.StatusInternalServerError, "it did not work: try again")
}

func body[T any](r *http.Request) (v T, err error) {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if dec.Decode(&v) != nil {
		return v, badRequest{"the body is not what this address takes"}
	}
	return v, nil
}

func (a *App) postOffer(r *http.Request) (int, any, error) {
	in, err := body[struct {
		Farm, Request, Name, Account, Kind string
		Grams                              int
	}](r)
	if err != nil {
		return 0, nil, err
	}
	if err := checkID(in.Farm, in.Request); err != nil {
		return 0, nil, err
	}
	if in.Account == "" || in.Grams <= 0 {
		return 0, nil, badRequest{"an offer needs an account and a weight"}
	}
	o := Offer{ID: in.Farm + "/" + in.Request, Farm: in.Farm, Name: in.Name, Account: in.Account, Kind: in.Kind, Grams: in.Grams}
	isNew, err := a.newOffer(r.Context(), o)
	code := http.StatusOK
	if isNew {
		code = http.StatusCreated
	}
	return code, map[string]string{"offer": o.ID}, err
}

// offerOf reads the offer's row: its id and its run.
func (a *App) offerOf(r *http.Request) (id string, ref workflow.RunRef, err error) {
	id = r.PathValue("farm") + "/" + r.PathValue("id")
	ref.Flow = a.intake.Name()
	err = a.db.QueryRowContext(r.Context(), `SELECT run FROM offers WHERE id = ?`, id).Scan(&ref.ID)
	return id, ref, err
}

func (a *App) getOffer(r *http.Request) (int, any, error) {
	id, ref, err := a.offerOf(r)
	if err != nil {
		return 0, nil, err
	}
	info, err := a.eng.Info(r.Context(), ref)
	return http.StatusOK, map[string]any{"offer": id, "status": info.Status, "accountQuestion": question(info.Progress, "account_question")}, err
}

func (a *App) postAccount(r *http.Request) (int, any, error) {
	in, err := body[NewAccount](r)
	if err != nil {
		return 0, nil, err
	}
	if in.Account == "" || in.Ask < 1 {
		return 0, nil, badRequest{"say which question this answers, and the account"}
	}
	_, ref, err := a.offerOf(r)
	if err != nil {
		return 0, nil, err
	}
	err = workflow.Send(r.Context(), a.eng, ref, newAccount, in)
	return http.StatusAccepted, map[string]string{"state": "noted"}, err
}

func (a *App) postReplacement(r *http.Request) (int, any, error) {
	in, err := body[struct{ Lot string }](r)
	if err != nil {
		return 0, nil, err
	}
	if err := checkID(in.Lot); err != nil {
		return 0, nil, err
	}
	id, _, err := a.offerOf(r)
	if err != nil {
		return 0, nil, err
	}
	answer, err := a.askReplace(r.Context(), id, in.Lot)
	return http.StatusOK, map[string]string{"answer": answer}, err
}

func (a *App) postParcel(r *http.Request) (int, any, error) {
	in, err := body[struct {
		Parcel, Farm, Offer string
		Warm                bool
	}](r)
	if err != nil {
		return 0, nil, err
	}
	if err := checkID(in.Parcel, in.Farm, in.Offer); err != nil {
		return 0, nil, err
	}
	return http.StatusAccepted, map[string]string{"parcel": in.Parcel}, a.parcelArrived(r.Context(), Parcel{ID: in.Parcel, Offer: in.Farm + "/" + in.Offer, Warm: in.Warm})
}

// parcelArrived gives the parcel to its offer, if that still waits for one, and starts the
// flow of the parcel, both in one transaction: so the first parcel that comes is the one that
// counts. The post's second call about a parcel finds the flow of the first and changes nothing.
func (a *App) parcelArrived(ctx context.Context, p Parcel) error {
	err := a.tx(ctx, func(tx *sql.Tx) error {
		_, err := a.parcel.Start(ctx, a.eng.Tx(tx), p, workflow.Key("parcel/"+p.ID), workflow.KeepKey(),
			workflow.Labels(map[string]string{lotLabel: p.Offer}))
		if errors.Is(err, workflow.ErrExists) && !errors.Is(err, workflow.ErrKeyConflict) {
			return nil
		}
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `UPDATE offers SET parcel = ?, warm = ? WHERE id = ? AND open = 1 AND parcel = ''`, p.ID, p.Warm, p.Offer)
		return err
	})
	a.eng.Wake()
	return err
}

// postBank takes the bank's call about a payment that it held back. Ref is what we gave it.
func (a *App) postBank(r *http.Request) (int, any, error) {
	in, err := body[struct {
		Ref, Payment string
		OK           bool
	}](r)
	if err != nil {
		return 0, nil, err
	}
	return http.StatusOK, map[string]string{"state": "noted"}, a.bankCalled(r.Context(), in.Ref, BankNews{in.Payment, in.OK})
}

func (a *App) bankCalled(ctx context.Context, ref string, n BankNews) error {
	err := workflow.Send(ctx, a.eng, workflow.RunRef{ID: workflow.RunID(ref)}, bankNews, n, workflow.DeliveryID(fmt.Sprint(n.Payment, "-", n.OK)))
	if errors.Is(err, workflow.ErrRunEnded) {
		return nil // we had asked the bank ourselves by then
	}
	return err
}

func (a *App) postLeft(r *http.Request) (int, any, error) {
	err := workflow.Send(r.Context(), a.eng, workflow.RunRef{ID: workflow.RunID(r.PathValue("run"))}, leftRoom, "out", workflow.DeliveryID("out"))
	return http.StatusOK, map[string]string{"state": "the room is free"}, err
}

func (a *App) postSale(r *http.Request) (int, any, error) {
	in, err := body[Sale](r)
	if err != nil {
		return 0, nil, err
	}
	if err := checkID(in.Name); err != nil {
		return 0, nil, err
	}
	if in.Shares < 1 || in.Shares > maxShares || in.Cents < 1 {
		return 0, nil, badRequest{"a sale has 1 to 200 shares and a price"}
	}
	_, isNew, err := a.openSale(r.Context(), in)
	code := http.StatusOK
	if isNew {
		code = http.StatusCreated
	}
	return code, map[string]string{"sale": in.Name}, err
}

func (a *App) getSale(r *http.Request) (int, any, error) {
	ref, state, shares, err := a.saleRun(r.Context(), r.PathValue("name"))
	if err != nil {
		return 0, nil, err
	}
	info, err := a.eng.Info(r.Context(), ref)
	return http.StatusOK, map[string]any{"state": state, "shares": shares, "status": info.Status, "progress": json.RawMessage(info.Progress)}, err
}

func (a *App) postBuyer(r *http.Request) (int, any, error) {
	in, err := body[struct {
		Request string
		Buyer
	}](r)
	if err != nil {
		return 0, nil, err
	}
	if err := checkID(in.Request, in.ID); err != nil {
		return 0, nil, err
	}
	if in.Account == "" {
		return 0, nil, badRequest{"a buyer needs an account"}
	}
	return http.StatusAccepted, map[string]string{"state": "paying"}, a.joinSale(r.Context(), r.PathValue("name"), in.Request, in.Buyer)
}

func (a *App) deleteBuyer(r *http.Request) (int, any, error) {
	out, err := a.leaveSale(r.Context(), r.PathValue("name"), r.PathValue("id"))
	return http.StatusOK, map[string]bool{"left": out}, err
}

func (a *App) postWeight(r *http.Request) (int, any, error) {
	in, err := body[struct {
		Request string
		Weight
	}](r)
	if err != nil {
		return 0, nil, err
	}
	if err := checkID(in.Request); err != nil {
		return 0, nil, err
	}
	if in.Kilos < 0 || in.CentsPerKilo < 0 {
		return 0, nil, badRequest{"a weight is not below 0"}
	}
	return http.StatusAccepted, map[string]string{"state": "noted"}, a.weigh(r.Context(), r.PathValue("name"), in.Request, in.Weight)
}
