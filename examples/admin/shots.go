package main

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/draw"
	"image/png"
	"io"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// shot is one picture: a view of the page, what is clicked there, and the text
// that says it is ready.
type shot struct {
	name   string
	view   string // after the #
	do     string // JavaScript, run once ready is there
	ready  string
	then   string // a second text, after do
	top    string // the CSS selector of what is at the top of the picture, "" for the page's own top
	height int
	dark   bool
}

func (s *shop) list() []shot {
	run := func(id string) string { return "/run/" + string(s.runs[id]) }
	preview := func(from string) string {
		return `const f=[...document.querySelectorAll('select')].at(-1); f.value='` + from + `'; f.dispatchEvent(new Event('change'));
			[...document.querySelectorAll('button')].find(b => b.textContent === 'Preview').click()`
	}
	return []shot{
		{name: "runs", view: "/runs", ready: "order", height: 660},
		{name: "failed", view: run("order-1003"), ready: "What to do", height: 860},
		{name: "preview", view: run("order-1003"), ready: "Preview", do: preview("courier#0"), then: "Reset now", top: "select", height: 355},
		{name: "refused", view: run("order-1004"), ready: "Preview", do: preview("charge#0"), then: "Ways on", top: "select", height: 415},
		{name: "system", view: "/system", ready: "Abilities", height: 560, dark: true},
	}
}

// shots starts the shop, opens each view in a headless Chrome and writes it
// as a PNG of few colours, so that the pictures stay small.
func shots(ctx context.Context, dir, chrome string) (err error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	s, err := open(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.close(ctx)) }()
	h, err := s.website(io.Discard)
	if err != nil {
		return err
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	b, err := startBrowser(ctx, chrome)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, b.close()) }()
	if err := b.open(srv.URL + "/login?as=maria"); err != nil {
		return err
	}
	for _, sh := range s.list() {
		raw, err := b.take(srv.URL+"/admin/ui/", sh)
		if err != nil {
			return fmt.Errorf("%s: %w", sh.name, err)
		}
		small, err := fewColours(raw)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, "admin-"+sh.name+".png"), small, 0o644); err != nil {
			return err
		}
		fmt.Printf("%s: %d KB\n", sh.name, len(small)/1024)
	}
	return nil
}

// browser talks to a Chrome over two pipes, in the DevTools protocol: JSON
// messages that end in a zero byte.
type browser struct {
	cmd     *exec.Cmd
	profile string
	in      io.WriteCloser
	out     *bufio.Reader
	id      int
	session string
}

const width = 1180

func startBrowser(ctx context.Context, chrome string) (*browser, error) {
	profile, err := os.MkdirTemp("", "admin-shots-")
	if err != nil {
		return nil, err
	}
	fromUs, in, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	out, toUs, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	b := &browser{profile: profile, in: in, out: bufio.NewReader(out)}
	b.cmd = exec.CommandContext(ctx, chrome, "--headless", "--remote-debugging-pipe", "--user-data-dir="+profile, "--lang=en-GB", "--hide-scrollbars", "about:blank")
	b.cmd.Env = append(os.Environ(), "TZ=UTC", "LANGUAGE=en_GB")
	b.cmd.ExtraFiles = []*os.File{fromUs, toUs} // 3 and 4 there
	if err := b.cmd.Start(); err != nil {
		return nil, errors.Join(err, os.RemoveAll(profile))
	}
	if err := errors.Join(fromUs.Close(), toUs.Close()); err != nil {
		return nil, err
	}
	var target struct{ TargetID string }
	if err := b.call("Target.createTarget", map[string]any{"url": "about:blank"}, &target); err != nil {
		return nil, err
	}
	var attached struct{ SessionID string }
	if err := b.call("Target.attachToTarget", map[string]any{"targetId": target.TargetID, "flatten": true}, &attached); err != nil {
		return nil, err
	}
	b.session = attached.SessionID
	return b, nil
}

func (b *browser) close() error {
	b.session = ""
	err := b.call("Browser.close", nil, nil)
	_ = b.cmd.Wait()
	return errors.Join(err, os.RemoveAll(b.profile))
}

// call sends one command and reads up to its answer.
func (b *browser) call(method string, params, answer any) error {
	b.id++
	msg := map[string]any{"id": b.id, "method": method}
	if params != nil {
		msg["params"] = params
	}
	if b.session != "" {
		msg["sessionId"] = b.session
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	if _, err := b.in.Write(append(raw, 0)); err != nil {
		return err
	}
	for {
		raw, err := b.out.ReadBytes(0)
		if err != nil {
			return fmt.Errorf("%s: %w", method, err)
		}
		var got struct {
			ID     int
			Result json.RawMessage
			Error  *struct{ Message string }
		}
		if err := json.Unmarshal(raw[:len(raw)-1], &got); err != nil {
			return err
		}
		switch {
		case got.ID != b.id: // an event
		case got.Error != nil:
			return fmt.Errorf("%s: %s", method, got.Error.Message)
		case answer == nil:
			return nil
		default:
			return json.Unmarshal(got.Result, answer)
		}
	}
}

func (b *browser) open(url string) error {
	return b.call("Page.navigate", map[string]any{"url": url}, nil)
}

// js runs code in the page and returns its value as text.
func (b *browser) js(code string) (string, error) {
	var got struct {
		Result           struct{ Value any }
		ExceptionDetails *struct{ Text string }
	}
	if err := b.call("Runtime.evaluate", map[string]any{"expression": "(() => {" + code + "})()", "returnByValue": true}, &got); err != nil {
		return "", err
	}
	if got.ExceptionDetails != nil {
		return "", errors.New(got.ExceptionDetails.Text)
	}
	return fmt.Sprint(got.Result.Value), nil
}

// wait returns once the page shows text.
func (b *browser) wait(text string) error {
	for range 100 {
		if body, err := b.js("return document.querySelector('main')?.innerText ?? ''"); err == nil && strings.Contains(body, text) {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("the page never showed %q", text)
}

func (b *browser) take(page string, s shot) ([]byte, error) {
	scheme := "light"
	if s.dark {
		scheme = "dark"
	}
	err := errors.Join(
		b.call("Emulation.setDeviceMetricsOverride", map[string]any{"width": width, "height": s.height, "deviceScaleFactor": 1, "mobile": false}, nil),
		b.call("Emulation.setEmulatedMedia", map[string]any{"features": []map[string]string{{"name": "prefers-color-scheme", "value": scheme}}}, nil),
		b.open("about:blank"), // or only the part after the # changes, and the old view answers
		b.open(page+"#"+s.view),
		b.wait(s.ready),
	)
	if err != nil {
		return nil, err
	}
	if s.do != "" {
		if _, err := b.js(s.do); err != nil {
			return nil, err
		}
		if err := b.wait(s.then); err != nil {
			return nil, err
		}
	}
	if s.top != "" { // the last one: the forms are at the end of the page
		if _, err := b.js(`const p=[...document.querySelectorAll('` + s.top + `')].at(-1).closest('.panel');
			window.scrollTo(0, p.getBoundingClientRect().top + scrollY - document.querySelector('.bar').offsetHeight - 10)`); err != nil {
			return nil, err
		}
	}
	var got struct{ Data string }
	if err := b.call("Page.captureScreenshot", map[string]any{"format": "png"}, &got); err != nil {
		return nil, err
	}
	return base64.StdEncoding.DecodeString(got.Data)
}

// fewColours writes a PNG again with its 64 most frequent colours.
func fewColours(raw []byte) ([]byte, error) {
	img, err := png.Decode(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	count := map[color.Color]int{}
	r := img.Bounds()
	for y := r.Min.Y; y < r.Max.Y; y++ {
		for x := r.Min.X; x < r.Max.X; x++ {
			count[color.RGBAModel.Convert(img.At(x, y))]++
		}
	}
	all := make([]color.Color, 0, len(count))
	for c := range count {
		all = append(all, c)
	}
	slices.SortFunc(all, func(a, b color.Color) int {
		return cmp.Or(cmp.Compare(count[b], count[a]), strings.Compare(fmt.Sprint(a), fmt.Sprint(b)))
	})
	small := image.NewPaletted(r, color.Palette(all[:min(len(all), 64)]))
	draw.Draw(small, r, img, r.Min, draw.Src)
	var out bytes.Buffer
	err = (&png.Encoder{CompressionLevel: png.BestCompression}).Encode(&out, small)
	return out.Bytes(), err
}
