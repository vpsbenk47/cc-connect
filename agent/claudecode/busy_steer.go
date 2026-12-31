package claudecode

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

var _ core.BusySteerSender = (*claudeSession)(nil)

const (
	// busySteerAckWait bounds how long a steered message may take to show up in
	// the CLI's own queue records before its delivery is reported as unknown.
	busySteerAckWait = 10 * time.Second
	// busySteerSettleWait bounds how long the end of a turn waits for those
	// records to say whether the turn read the message.
	busySteerSettleWait = 3 * time.Second
	// busySteerInitWait bounds how long a message waits for the turn to begin.
	busySteerInitWait = 10 * time.Second
	busySteerPoll     = 50 * time.Millisecond
)

// steeredInput is a user message written to stdin while a turn was running.
type steeredInput struct {
	text        string
	attachments bool // the CLI records no content when it queues multi-part messages
}

type steeredState int

const (
	steeredUnseen steeredState = iota // no record yet
	steeredQueued                     // in the CLI's queue, or opened a turn that has not reported init yet
	steeredRead                       // read by the running turn
)

// SupportsBusySteer: stream-json input accepts user messages at any time.
func (cs *claudeSession) SupportsBusySteer() bool { return true }

// SendBusySteer writes a user message while a turn is running. The CLI hands it
// to the model at the next tool boundary or, when the turn ends first, runs it
// as a turn of its own right after the result. handleResult folds such a turn
// into the running one, so the engine always sees a single terminal event.
//
// A successful write is not taken as acceptance: the CLI records every input it
// queues in the session transcript, and that record is the acknowledgement.
func (cs *claudeSession) SendBusySteer(ctx context.Context, text, messageID string, images []core.ImageAttachment, files []core.FileAttachment) (core.SteerResult, error) {
	reject := func(reason string) (core.SteerResult, error) {
		return core.SteerResult{}, &core.SteerNotAcceptedError{Err: errors.New("claudecode: " + reason)}
	}
	if err := ctx.Err(); err != nil {
		return core.SteerResult{}, &core.SteerNotAcceptedError{Err: err}
	}
	if !cs.alive.Load() {
		return reject("session process is not running")
	}
	if strings.HasPrefix(strings.TrimSpace(text), "/") {
		// CLI slash commands only run at the start of a turn.
		return reject("slash commands cannot join a running turn")
	}

	// One message at a time from here to the write, so that they keep their
	// order. Before init the turn cannot be told apart from the next one.
	cs.steerSendMu.Lock()
	unlockSend := sync.OnceFunc(cs.steerSendMu.Unlock)
	defer unlockSend()
	for deadline := time.Now().Add(busySteerInitWait); ; time.Sleep(busySteerPoll) {
		cs.steerMu.Lock()
		if !cs.turnActive.Load() {
			cs.steerMu.Unlock()
			return reject("no turn is running")
		}
		if !cs.turnInitAt.IsZero() {
			break // keeps steerMu
		}
		cs.steerMu.Unlock()
		if ctx.Err() != nil || !cs.alive.Load() || time.Now().After(deadline) {
			return reject("the turn has not started")
		}
	}
	path := cs.transcriptPath()
	if path == "" {
		cs.steerMu.Unlock()
		return reject("no session transcript to confirm delivery")
	}
	if cs.cancelWaiting() {
		// It would be stopped together with the turn.
		cs.steerMu.Unlock()
		return reject("the turn is being stopped")
	}
	if len(cs.steered) == 0 {
		cs.steerSince = time.Now()
		cs.steerOffset = 0
		if st, err := os.Stat(path); err == nil {
			cs.steerOffset = st.Size()
		}
	}
	input := &steeredInput{text: strings.TrimSpace(text), attachments: len(images)+len(files) > 0}
	if input.text == "" {
		input.text = "Please analyze the attached" // what Send writes instead
	}
	cs.steered = append(cs.steered, input)
	sent := append([]*steeredInput(nil), cs.steered...)
	since, offset := cs.steerSince, cs.steerOffset
	cs.steerMu.Unlock()

	err := cs.Send(text, messageID, images, files)
	unlockSend()
	if err != nil {
		cs.steerMu.Lock()
		for i, s := range cs.steered {
			if s == input {
				cs.steered = append(cs.steered[:i:i], cs.steered[i+1:]...)
				break
			}
		}
		cs.steerMu.Unlock()
		// The CLI only acts on complete lines, so a failed write is not input.
		return core.SteerResult{}, &core.SteerNotAcceptedError{Err: err}
	}

	deadline := time.NewTimer(busySteerAckWait)
	defer deadline.Stop()
	tick := time.NewTicker(busySteerPoll)
	defer tick.Stop()
	for {
		if states, _ := steeredStates(path, offset, since, time.Time{}, sent); states[len(sent)-1] != steeredUnseen {
			return core.SteerResult{Disposition: core.SteerQueued}, nil
		}
		select {
		case <-tick.C:
		case <-deadline.C:
			return core.SteerResult{Disposition: core.SteerUnconfirmed}, fmt.Errorf("claudecode: no queue record within %s", busySteerAckWait)
		case <-ctx.Done():
			return core.SteerResult{Disposition: core.SteerUnconfirmed}, ctx.Err()
		case <-cs.done:
			return core.SteerResult{Disposition: core.SteerUnconfirmed}, errors.New("claudecode: process exited before confirming the message")
		}
	}
}

// endTurn is called when a turn's result is read. It reports whether the CLI
// goes on with another turn that a steered message is waiting for; otherwise
// the turn is marked as finished. No steered message can slip in between:
// SendBusySteer registers under the same lock and only while turnActive is set.
func (cs *claudeSession) endTurn() (followUp bool) {
	cs.steerMu.Lock()
	initAt := cs.turnInitAt
	cs.turnInitAt = time.Time{}
	cs.steerMu.Unlock()
	deadline := time.Now().Add(busySteerSettleWait)
	for {
		cs.steerMu.Lock()
		sent, since, offset := append([]*steeredInput(nil), cs.steered...), cs.steerSince, cs.steerOffset
		if len(sent) == 0 {
			cs.turnActive.Store(false)
			cs.steerMu.Unlock()
			return false
		}
		cs.steerMu.Unlock()

		var open []*steeredInput
		seen := true
		states, nextTurn := steeredStates(cs.transcriptPath(), offset, since, initAt, sent)
		for i, st := range states {
			if st != steeredRead {
				open = append(open, sent[i])
				seen = seen && st == steeredQueued
			}
		}
		switch {
		case initAt.IsZero():
			// The turn failed before it began, so there is nothing to tell the
			// turns apart by. Waiting for another result could be forever.
			open = nil
		case len(open) == 0:
		case seen && nextTurn:
			followUp = true
		case cs.ctx.Err() != nil || time.Now().After(deadline):
			slog.Warn("claudeSession: steered message outcome unknown; treating the turn as finished",
				"session_id", cs.CurrentSessionID(), "open", len(open))
			open = nil
			deadline = time.Now().Add(busySteerSettleWait) // for messages registered meanwhile
		default:
			time.Sleep(busySteerPoll)
			continue
		}
		cs.steerMu.Lock()
		// Messages registered meanwhile stay; the follow-up turn, or the next
		// pass of this loop, settles them.
		cs.steered = append(open, cs.steered[min(len(sent), len(cs.steered)):]...)
		cs.steerMu.Unlock()
		if followUp {
			return true
		}
	}
}

// mergeTurnEnd reports two consecutive turns as one: the text of both in order,
// and the usage of both. If the second one failed, the first answer still
// stands and the error is added to it.
func mergeTurnEnd(first, last core.Event) core.Event {
	text, more := strings.TrimSpace(first.Content), strings.TrimSpace(last.Content)
	if last.Type == core.EventError && text != "" {
		more = steeredTurnError(last)
		first.InputTokens, first.OutputTokens = first.InputTokens+last.InputTokens, first.OutputTokens+last.OutputTokens
		first.Content = first.Content + "\n\n" + more
		return first
	}
	switch {
	case text != "" && more != "":
		last.Content = first.Content + "\n\n" + last.Content
	case text != "":
		last.Content = first.Content
	}
	last.InputTokens += first.InputTokens
	last.OutputTokens += first.OutputTokens
	last.CacheCreationInputTokens += first.CacheCreationInputTokens
	last.CacheReadInputTokens += first.CacheReadInputTokens
	return last
}

func steeredTurnError(evt core.Event) string {
	return fmt.Sprintf("⚠️ %v", evt.Error)
}

// steeredStates reads the CLI's records written since the first steered message.
//
// The CLI records "enqueue" when it gets a message. The running turn reading it
// is recorded as "remove". Otherwise the message opens a turn of its own: the
// CLI records "dequeue" and the user message, and only then reports init on
// stdout. So a user message recorded before the running turn's init belongs to
// that turn. nextTurn reports a "dequeue" after that init: the CLI has begun
// another turn, for one of these messages or for something queued before them.
func steeredStates(path string, offset int64, since, initAt time.Time, sent []*steeredInput) (states []steeredState, nextTurn bool) {
	states = make([]steeredState, len(sent))
	if path == "" {
		return states, false
	}
	f, err := os.Open(path)
	if err != nil {
		return states, false
	}
	defer func() { _ = f.Close() }()
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return states, false
	}
	// set moves the first message in state from that matches to state to.
	set := func(from, to steeredState, match func(*steeredInput) bool) bool {
		for i, m := range sent {
			if states[i] == from && match(m) {
				states[i] = to
				return true
			}
		}
		return false
	}

	r := bufio.NewReader(f)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return states, nextTurn // a partial last line is read on the next poll
		}
		if !strings.Contains(line, `"queue-operation"`) && !strings.Contains(line, `"type":"user"`) {
			continue
		}
		var rec struct {
			Type      string    `json:"type"`
			Operation string    `json:"operation"`
			Timestamp time.Time `json:"timestamp"`
			Content   *string   `json:"content"`
			Message   struct {
				Content json.RawMessage `json:"content"`
			} `json:"message"`
		}
		// Records are stamped in milliseconds.
		if json.Unmarshal([]byte(line), &rec) != nil || rec.Timestamp.Before(since.Truncate(time.Millisecond)) {
			continue
		}
		text := ""
		if rec.Content != nil {
			text = strings.TrimSpace(*rec.Content)
		}
		same := func(m *steeredInput) bool { return m.text == text }
		within := func(m *steeredInput) bool { return strings.Contains(text, m.text) }
		switch {
		case rec.Type == "user":
			text = userRecordText(rec.Message.Content)
			if text == "" || strings.HasPrefix(text, "<task-notification>") || rec.Timestamp.After(initAt) {
				continue
			}
			// Messages that wait together are merged into one.
			if !set(steeredQueued, steeredRead, same) {
				for set(steeredQueued, steeredRead, within) {
				}
			}
		case rec.Type != "queue-operation":
		case rec.Operation == "enqueue":
			set(steeredUnseen, steeredQueued, func(m *steeredInput) bool {
				return rec.Content == nil && m.attachments || rec.Content != nil && !m.attachments && same(m)
			})
		case rec.Operation == "remove":
			// A multi-part message is removed with the text of all its parts.
			if !set(steeredQueued, steeredRead, same) {
				set(steeredQueued, steeredRead, func(m *steeredInput) bool { return m.attachments && within(m) })
			}
		case rec.Operation == "dequeue":
			nextTurn = nextTurn || rec.Timestamp.After(initAt)
		}
	}
}

// userRecordText returns what the user wrote, or "" for tool results.
func userRecordText(content json.RawMessage) string {
	var text string
	if json.Unmarshal(content, &text) == nil {
		return strings.TrimSpace(text)
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if json.Unmarshal(content, &parts) != nil {
		return ""
	}
	var texts []string
	for _, p := range parts {
		if p.Type == "text" {
			texts = append(texts, p.Text)
		}
	}
	return strings.TrimSpace(strings.Join(texts, "\n"))
}
