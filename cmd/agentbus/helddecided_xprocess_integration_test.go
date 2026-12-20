//go:build integration

package main

// store.HeldTurns seeks an approval's decision on its request's session and
// turn, so every writer of approval.decided must record it on the request's
// own session and turn, or that turn reads waiting-for-approval for good.
// There are three writers, each driven here with control and a separate runner
// process:
//
//   - a person's answer, through POST /api/v0/approvals/{id}
//     (api/approvals.go, recordDecision);
//   - control's tool gate ending a held tool call itself, here on a dropped
//     connection (api/toolgate.go, recordHoldEnded). Its other ending, no
//     answer in the hold's window, takes gateway.HoldTimeout (60 s) on control,
//     which the binary has no test knob for; both endings record through that
//     same recordHoldEnded, so one of them pins it;
//   - a runner's gateway timing out its hold (gateway/hold.go, recordDecided),
//     pushed to control through the runner protocol (jobs/record.go).
//
// Each test reads HeldTurns from control's own record, beside control, and
// checks the decision event itself names its request's session and turn: so it
// fails on a decision recorded on another turn however HeldTurns matches one
// (12-20: each was shown failing by recording the decision on turn+"-other").
//
// Every turn here is a Sandbox turn, because only a Sandbox turn runs under
// the person's permission rules (queue.RulesApply): a Copy or Direct turn runs
// under settings.NoRules, where nothing is on ask and no call is ever held.

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/staysup/agentbus/store"
)

// approvalRow is one approval event of a session's record, where it was
// recorded.
type approvalRow struct {
	Kind     string `json:"kind"`
	Session  string `json:"session"`
	Turn     string `json:"turn"`
	Approval string `json:"approval"`
	Text     string `json:"text"`
}

// approvalRows are the approval.requested and approval.decided events of a
// session's record, oldest first.
func (x *xproc) approvalRows(session string) []approvalRow {
	x.t.Helper()
	code, b := x.get("/api/v0/sessions/" + session + "/events")
	if code != 200 {
		x.t.Fatalf("GET events: %d %s", code, b)
	}
	var page struct {
		Events []approvalRow `json:"events"`
	}
	if err := json.Unmarshal(b, &page); err != nil {
		x.t.Fatalf("events: %v: %s", err, b)
	}
	var out []approvalRow
	for _, e := range page.Events {
		if e.Kind == "approval.requested" || e.Kind == "approval.decided" {
			out = append(out, e)
		}
	}
	return out
}

// heldOnControl is store.HeldTurns of one turn, read from control's own
// record, opened read-only beside control, which holds it open.
func (x *xproc) heldOnControl(session, turn string) map[string]bool {
	x.t.Helper()
	st, err := store.OpenReadOnly(filepath.Join(x.serverHome, "events.db"))
	if err != nil {
		x.t.Fatal(err)
	}
	defer st.Close()
	held, err := st.HeldTurns([]store.TurnRef{{Session: session, Turn: turn}})
	if err != nil {
		x.t.Fatal(err)
	}
	return held
}

// waitRequested waits for turn's approval.requested in session's record and
// for HeldTurns to hold the turn, and returns the request.
func waitRequested(t *testing.T, x *xproc, session, turn string) approvalRow {
	t.Helper()
	var req approvalRow
	waitFor(t, "the held call's approval.requested on control", func() bool {
		for _, e := range x.approvalRows(session) {
			if e.Kind == "approval.requested" {
				req = e
				return true
			}
		}
		return false
	})
	if req.Session != session || req.Turn != turn || req.Approval == "" {
		t.Fatalf("approval.requested %+v, want one of session %s, turn %s", req, session, turn)
	}
	if !x.heldOnControl(session, turn)[turn] {
		t.Fatalf("HeldTurns misses turn %s while its call is held", turn)
	}
	return req
}

// checkDecidedOnRequest waits for req's approval.decided in the record, checks
// it names req's session and turn and its text holds want, and that HeldTurns
// no longer holds the turn.
func checkDecidedOnRequest(t *testing.T, x *xproc, req approvalRow, want string) {
	t.Helper()
	var dec []approvalRow
	waitFor(t, "approval.decided on control", func() bool {
		dec = dec[:0]
		for _, e := range x.approvalRows(req.Session) {
			if e.Kind == "approval.decided" && e.Approval == req.Approval {
				dec = append(dec, e)
			}
		}
		return len(dec) > 0
	})
	if len(dec) != 1 {
		t.Fatalf("approval.decided %+v, want one", dec)
	}
	if d := dec[0]; d.Session != req.Session || d.Turn != req.Turn {
		t.Fatalf("approval.decided recorded on session %q turn %q, want its request's, %q %q", d.Session, d.Turn, req.Session, req.Turn)
	}
	if !strings.Contains(dec[0].Text, want) {
		t.Fatalf("approval.decided text %q, want %q in it", dec[0].Text, want)
	}
	if held := x.heldOnControl(req.Session, req.Turn); held[req.Turn] {
		t.Fatalf("HeldTurns still holds turn %s after its approval.decided: %v", req.Turn, held)
	}
}

// A person's answer on control to a call held on a runner's gateway.
func TestXProcHeldClearsOnAPersonsAnswer(t *testing.T) {
	t.Parallel()
	folder := t.TempDir()
	upstream := askStreamUpstream(t)
	defer upstream.Close()

	x := startServerUpstream(t, upstream.URL, "claude")
	setAskRule(t, x)
	x.setAgentEnv("ABTEST_FAKE_CALL=1")
	x.addRunner("far", folder)
	fs := x.folders()
	code, st := x.startTurnX(map[string]any{"agent": "claude", "folder_ref": fs[0].Ref,
		"machine": fs[0].Machine, "prompt": "do a thing", "mode": "sandbox"})
	if code/100 != 2 || st.Session == "" {
		t.Fatalf("POST /api/v0/turns: %d %+v", code, st)
	}
	req := waitRequested(t, x, st.Session, st.Turn)
	if code, b := x.post("/api/v0/approvals/"+req.Approval, map[string]any{"decision": "refuse"}); code != 204 {
		t.Fatalf("decide refuse: %d %s", code, b)
	}
	checkDecidedOnRequest(t, x, req, "refused")
}

// A runner's gateway that times out its hold records approval.decided itself,
// and control's record takes it on the request's turn.
func TestXProcHeldClearsOnARunnersTimeout(t *testing.T) {
	t.Parallel()
	folder := t.TempDir()
	upstream := askStreamUpstream(t)
	defer upstream.Close()

	x := startServerUpstream(t, upstream.URL, "claude")
	setAskRule(t, x)
	// Shorten the runner's hold so it times out on its own, well inside the
	// test, as in TestXProcHoldTimesOutReachesControl. The test never reads
	// the call while it is held, so the hold's length matters only for speed.
	x.setAgentEnv("ABTEST_FAKE_CALL=1", "AGENTBUS_TEST_HOLD_MS=600")
	x.addRunner("far", folder)
	fs := x.folders()
	code, st := x.startTurnX(map[string]any{"agent": "claude", "folder_ref": fs[0].Ref,
		"machine": fs[0].Machine, "prompt": "do a thing", "mode": "sandbox"})
	if code/100 != 2 || st.Session == "" {
		t.Fatalf("POST /api/v0/turns: %d %+v", code, st)
	}
	// The request is read from the record, which keeps it; HeldTurns is read
	// only after the decision, as a loaded machine can let the hold pass unseen.
	var req approvalRow
	waitFor(t, "the held call's approval.requested on control", func() bool {
		for _, e := range x.approvalRows(st.Session) {
			if e.Kind == "approval.requested" {
				req = e
				return true
			}
		}
		return false
	})
	if req.Session != st.Session || req.Turn != st.Turn {
		t.Fatalf("approval.requested %+v, want one of turn %s", req, st.Turn)
	}
	checkDecidedOnRequest(t, x, req, "no one answered")
}

// Control's tool gate holds an agent's ask_agent call (an app, gated by name
// like any tool); the agent's connection drops when its turn is stopped, and
// the gate records approval.decided itself. The saved agent is Direct, which
// the turn narrows to Sandbox, so the turn runs under the person's rules and
// its ask_agent call is held.
func TestXProcHeldClearsOnAToolGateEnding(t *testing.T) {
	t.Parallel()
	folder := t.TempDir()
	x := startServer(t, "claude")
	code, raw := x.post("/api/v0/agents", map[string]any{"name": "Lead", "harness": "claude", "access": "subscription", "mode": "direct"})
	var lead struct {
		ID string `json:"id"`
	}
	if code != 201 || json.Unmarshal(raw, &lead) != nil || lead.ID == "" {
		t.Fatalf("save Lead: %d %s", code, raw)
	}
	setAskEntries(t, x, "ask_agent")
	out := filepath.Join(t.TempDir(), "mcp-out")
	call, _ := json.Marshal(map[string]any{"name": "ask_agent", "arguments": map[string]any{"agent": lead.ID, "prompt": "do the work"}})
	x.setAgentEnv("ABTEST_FAKE_MCP_PROMPT=ask someone", "ABTEST_FAKE_MCP="+string(call), "ABTEST_FAKE_MCP_OUT="+out)
	x.addRunner("far", folder)
	fs := x.folders()
	code, st := x.startTurnX(map[string]any{"agent": lead.ID, "folder_ref": fs[0].Ref,
		"machine": fs[0].Machine, "prompt": "ask someone", "mode": "sandbox"})
	if code/100 != 2 || st.Session == "" {
		t.Fatalf("the lead's turn: %d %+v", code, st)
	}
	req := waitRequested(t, x, st.Session, st.Turn)
	if code, raw := x.post("/api/v0/turns/"+st.Turn+"/stop", map[string]any{}); code/100 != 2 {
		t.Fatalf("stop: %d %s", code, raw)
	}
	checkDecidedOnRequest(t, x, req, "connection closed")
}
