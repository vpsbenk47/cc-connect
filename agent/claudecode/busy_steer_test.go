package claudecode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

// Record sequences below were captured from Claude Code 2.1.358. Times are
// seconds; the running turn's init was read at 1.
func TestSteeredStates(t *testing.T) {
	base := time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)
	stamp := func(sec float64) string {
		return base.Add(time.Duration(sec * float64(time.Second))).Format("2006-01-02T15:04:05.000Z")
	}
	op := func(sec float64, operation, content string) string {
		if content != "" {
			content = fmt.Sprintf(`,"content":%q`, content)
		}
		return fmt.Sprintf(`{"type":"queue-operation","operation":%q,"timestamp":%q%s}`+"\n", operation, stamp(sec), content)
	}
	user := func(sec float64, text string) string {
		return fmt.Sprintf(`{"type":"user","timestamp":%q,"message":{"role":"user","content":%q}}`+"\n", stamp(sec), text)
	}
	parts := func(sec float64, text string) string {
		return fmt.Sprintf(`{"type":"user","timestamp":%q,"message":{"role":"user","content":[{"type":"image"},{"type":"text","text":%q}]}}`+"\n", stamp(sec), text)
	}
	const note, saved = "<task-notification>\nb and c are done", "\n\n(Images also saved locally: x)"
	two := []*steeredInput{{text: "b"}, {text: "c"}}
	image := []*steeredInput{{text: "b", attachments: true}}
	unseen, queued, read := steeredUnseen, steeredQueued, steeredRead
	for _, tc := range []struct {
		name string
		log  string
		sent []*steeredInput
		want []steeredState
		next bool
	}{
		{"no record", "", two, []steeredState{unseen, unseen}, false},
		{"read by the turn", op(3, "enqueue", "b") + op(4, "enqueue", "c") + op(8, "remove", "b") + op(8, "remove", "c"), two, []steeredState{read, read}, false},
		{"still queued", op(3, "enqueue", "b") + op(4, "enqueue", "c"), two, []steeredState{queued, queued}, false},
		{"opens the next turn", op(3, "enqueue", "b") + op(10, "dequeue", "") + user(10.01, "b"), two[:1], []steeredState{queued}, true},
		{"one read, one late", op(3, "enqueue", "b") + op(5, "remove", "b") + op(9, "enqueue", "c") + op(10, "dequeue", "") + user(10.01, "c"), two, []steeredState{read, queued}, true},
		{"opened this turn", op(0.5, "enqueue", "b") + op(0.8, "dequeue", "") + user(0.9, "b"), two[:1], []steeredState{read}, false},
		{"merged into one", op(0.5, "enqueue", "hello") + op(0.5, "enqueue", "b") + op(0.5, "enqueue", "c") + op(0.6, "dequeue", "") + user(0.9, "hello\nb\nc"), two, []steeredState{read, read}, false},
		{"a notification goes first", op(3, "enqueue", "b") + op(10, "dequeue", "") + user(10.01, note), two[:1], []steeredState{queued}, true},
		{"the notification's turn is running", op(0.2, "enqueue", "b") + op(0.8, "dequeue", "") + user(0.9, note), two[:1], []steeredState{queued}, false},
		{"image opens the next turn", op(3, "enqueue", "") + op(10, "dequeue", "") + parts(10.01, "b"+saved), image, []steeredState{queued}, true},
		{"image opened this turn", op(0.5, "enqueue", "") + op(0.8, "dequeue", "") + parts(0.9, "b"+saved), image, []steeredState{read}, false},
		{"image read by the turn", op(3, "enqueue", "") + op(5, "remove", "b"+saved), image, []steeredState{read}, false},
	} {
		path := filepath.Join(t.TempDir(), "s.jsonl")
		if err := os.WriteFile(path, []byte(tc.log), 0o600); err != nil {
			t.Fatal(err)
		}
		got, next := steeredStates(path, 0, base, base.Add(time.Second), tc.sent)
		if !slices.Equal(got, tc.want) || next != tc.next {
			t.Errorf("%s: states=%v next=%v, want %v %v", tc.name, got, next, tc.want, tc.next)
		}
	}
}

// steerHarness is a session whose stdin is a fake CLI: it records what is
// written and lets the test append the CLI's queue records.
type steerHarness struct {
	t    *testing.T
	cs   *claudeSession
	path string
	in   chan map[string]any
}

type steerStdin struct{ in chan map[string]any }

func (w steerStdin) Write(b []byte) (int, error) {
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		return 0, err
	}
	w.in <- m
	return len(b), nil
}
func (steerStdin) Close() error { return nil }

func newSteerHarness(t *testing.T) *steerHarness {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	h := &steerHarness{t: t, path: filepath.Join(t.TempDir(), "s.jsonl"), in: make(chan map[string]any, 16)}
	h.cs = &claudeSession{
		workDir: t.TempDir(), ctx: ctx, cancel: cancel, stdin: steerStdin{h.in},
		events: make(chan core.Event, 16), done: make(chan struct{}), transcriptOverride: h.path,
	}
	h.cs.alive.Store(true)
	h.cs.turnActive.Store(true)
	h.init()
	return h
}

// init is the CLI reporting that a turn has begun.
func (h *steerHarness) init() {
	h.cs.steerMu.Lock()
	h.cs.turnInitAt = time.Now()
	h.cs.steerMu.Unlock()
	time.Sleep(2 * time.Millisecond) // records are stamped in milliseconds
}

// opens is the CLI taking text from its queue to start a turn with it.
func (h *steerHarness) opens(text string) {
	h.record("dequeue", "")
	h.write(map[string]any{"type": "user", "message": map[string]any{"role": "user", "content": text}})
}

func (h *steerHarness) record(operation, content string) {
	h.t.Helper()
	rec := map[string]any{"type": "queue-operation", "operation": operation}
	if content != "" {
		rec["content"] = content
	}
	h.write(rec)
}

func (h *steerHarness) write(rec map[string]any) {
	h.t.Helper()
	rec["timestamp"] = time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
	b, _ := json.Marshal(rec)
	f, err := os.OpenFile(h.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if _, err := f.Write(append(b, '\n')); err != nil {
		h.t.Fatal(err)
	}
}

// next returns the next message or interrupt written to the CLI.
func (h *steerHarness) next() map[string]any {
	h.t.Helper()
	for {
		select {
		case m := <-h.in:
			if req, _ := m["request"].(map[string]any); m["type"] == "user" || req["subtype"] == "interrupt" {
				return m
			}
		case <-time.After(5 * time.Second):
			h.t.Fatal("nothing written to the CLI")
		}
	}
}

func (h *steerHarness) steer(text string) {
	h.t.Helper()
	done := make(chan error, 1)
	var res core.SteerResult
	go func() {
		var err error
		res, err = h.cs.SendBusySteer(context.Background(), text, "m", nil, nil)
		done <- err
	}()
	h.next()
	h.record("enqueue", text)
	if err := <-done; err != nil || res.Disposition != core.SteerQueued {
		h.t.Fatalf("SendBusySteer = %+v, %v", res, err)
	}
}

func (h *steerHarness) result(text string) {
	h.cs.handleResult(map[string]any{"type": "result", "subtype": "success", "result": text})
}

// wantEvents checks everything the engine got: streamed text, then one result.
func (h *steerHarness) wantEvents(content string, texts ...string) {
	h.t.Helper()
	var got []string
	for len(h.cs.events) > 0 {
		evt := <-h.cs.events
		switch {
		case evt.Type == core.EventText:
			got = append(got, evt.Content)
		case evt.Type != core.EventResult || !evt.Done || evt.Content != content || len(h.cs.events) != 0:
			h.t.Fatalf("event = %+v (%d more), want a last result %q", evt, len(h.cs.events), content)
		default:
			if !slices.Equal(got, texts) {
				h.t.Fatalf("texts = %q, want %q", got, texts)
			}
			return
		}
	}
	h.t.Fatal("no terminal event")
}

func (h *steerHarness) wantGoingOn() {
	h.t.Helper()
	if h.cs.foldedResult == nil || !h.cs.turnActive.Load() {
		h.t.Fatal("the result ended the turn")
	}
}

func TestSendBusySteer_ReadByRunningTurn(t *testing.T) {
	h := newSteerHarness(t)
	h.steer("also check b")
	h.record("remove", "also check b")
	h.result("a and b")
	h.wantEvents("a and b")
	if h.cs.turnActive.Load() {
		t.Fatal("turn still active")
	}
}

func TestSendBusySteer_LateMessageContinuesTheTurn(t *testing.T) {
	h := newSteerHarness(t)
	h.steer("also check b")
	go func() {
		time.Sleep(100 * time.Millisecond) // the CLI goes on after its result
		h.opens("also check b")
	}()
	h.result("a is fine")
	h.wantGoingOn()
	h.init()
	h.result("b too")
	h.wantEvents("a is fine\n\nb too", "\n\n")
	if h.cs.turnActive.Load() {
		t.Fatal("turn still active")
	}
}

// The result may be read long after the CLI went on, when a slow platform
// holds up the event channel.
func TestSendBusySteer_LateMessageWithASlowReader(t *testing.T) {
	h := newSteerHarness(t)
	h.steer("also check b")
	h.opens("also check b")
	time.Sleep(700 * time.Millisecond)
	h.result("a is fine")
	h.wantGoingOn()
	h.init()
	h.result("b too")
	h.wantEvents("a is fine\n\nb too", "\n\n")
}

func TestSendBusySteer_NotificationAnsweredFirst(t *testing.T) {
	h := newSteerHarness(t)
	h.steer("also check b")
	h.opens("<task-notification>also check b</task-notification>")
	h.result("a is fine")
	h.wantGoingOn()
	h.init()
	h.opens("also check b")
	h.result("task done")
	h.wantGoingOn()
	h.init()
	h.result("b too")
	h.wantEvents("a is fine\n\ntask done\n\nb too", "\n\n", "\n\n")
}

func TestSendBusySteer_LateMessagesMergedIntoOneTurn(t *testing.T) {
	h := newSteerHarness(t)
	h.steer("also check b")
	h.steer("and c")
	h.opens("also check b\nand c")
	h.result("a is fine")
	h.wantGoingOn()
	h.cs.handleAssistant(map[string]any{"message": map[string]any{"content": []any{map[string]any{"type": "thinking", "thinking": "hmm"}}}})
	h.init()
	h.result("b and c too")
	h.wantEvents("a is fine\n\nb and c too", "\n\n") // and no thinking
}

func TestSendBusySteer_WaitsForTheTurnToBegin(t *testing.T) {
	h := newSteerHarness(t)
	h.cs.turnInitAt = time.Time{}
	go func() {
		time.Sleep(150 * time.Millisecond)
		if len(h.in) != 0 {
			t.Error("written before the turn began")
		}
		h.init()
	}()
	h.steer("b")
}

// Without an init there will be no other result to wait for.
func TestSendBusySteer_FollowUpEndsBeforeItBegins(t *testing.T) {
	h := newSteerHarness(t)
	h.steer("also check b")
	h.opens("also check b")
	h.result("a is fine")
	h.wantGoingOn()
	h.result("")
	h.wantEvents("a is fine", "\n\n")
	if h.cs.turnActive.Load() {
		t.Fatal("turn still active")
	}
}

func TestSendBusySteer_LateMessageFails(t *testing.T) {
	h := newSteerHarness(t)
	h.steer("also check b")
	h.opens("also check b")
	h.result("a is fine")
	h.init()
	h.cs.handleResult(map[string]any{"type": "result", "subtype": "success", "is_error": true, "api_error": "usage_limit_reached"})
	h.wantEvents("a is fine\n\n⚠️ quota exhausted", "\n\n", "⚠️ quota exhausted")
}

func TestSendBusySteer_StopAlsoCoversTheLateMessage(t *testing.T) {
	h := newSteerHarness(t)
	h.steer("also check b")
	stopped := make(chan error, 1)
	go func() { stopped <- h.cs.CancelTurn() }()
	h.next()
	h.opens("also check b")
	interrupted := map[string]any{"type": "result", "subtype": "error_during_execution", "is_error": true}
	h.cs.handleResult(interrupted)
	h.next() // second interrupt, for the turn the CLI opened with the message
	select {
	case err := <-stopped:
		t.Fatalf("stop reported before the follow-up turn ended: %v", err)
	default:
	}
	h.cs.handleResult(interrupted)
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	h.wantEvents("")
}

func TestSendBusySteer_RejectedBeforeWriting(t *testing.T) {
	for name, tc := range map[string]struct {
		text  string
		setup func(*steerHarness)
	}{
		"idle":          {"x", func(h *steerHarness) { h.cs.turnActive.Store(false) }},
		"dead":          {"x", func(h *steerHarness) { h.cs.alive.Store(false) }},
		"slash command": {"/compact", func(*steerHarness) {}},
		"stopping":      {"x", func(h *steerHarness) { h.cs.beginCancelWait() }},
		"no transcript": {"x", func(h *steerHarness) { h.cs.transcriptOverride = "" }},
	} {
		t.Run(name, func(t *testing.T) {
			h := newSteerHarness(t)
			tc.setup(h)
			_, err := h.cs.SendBusySteer(context.Background(), tc.text, "m", nil, nil)
			var rejected *core.SteerNotAcceptedError
			if !errors.As(err, &rejected) {
				t.Fatalf("err = %v, want SteerNotAcceptedError", err)
			}
			if len(h.in) != 0 {
				t.Fatal("a rejected message was written to the CLI")
			}
		})
	}
}
