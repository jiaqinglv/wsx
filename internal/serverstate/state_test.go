package serverstate

import "testing"

func TestStatePredicates(t *testing.T) {
	cases := []struct {
		state    State
		run      bool
		stopped  bool
		stopping bool
		canStart bool
	}{
		{StateCreated, false, false, false, true},
		{StateRunning, true, false, false, false},
		{StateStopping, false, false, true, false},
		{StateStopped, false, true, true, false},
	}
	for _, tc := range cases {
		if tc.state.IsRunning() != tc.run ||
			tc.state.IsStopped() != tc.stopped ||
			tc.state.IsStoppingOrStopped() != tc.stopping ||
			tc.state.CanStart() != tc.canStart {
			t.Fatalf("state %d predicates mismatch", tc.state)
		}
	}
}

func TestStageString(t *testing.T) {
	names := map[Stage]string{
		StagePrecheck:       "precheck",
		StageHeartbeat:      "heartbeat",
		StageWaitInFlight:   "waitInFlight",
		StageCloseClients:   "closeClients",
		StageHTTPShutdown:   "httpShutdown",
		StageWaitGroup:      "waitGroup",
		StageReleaseTask:    "releaseTask",
		StageDrainCallbacks: "drainCallbacks",
		StageClearSpaces:    "clearSpaces",
	}
	for stage, want := range names {
		if got := stage.String(); got != want {
			t.Fatalf("Stage(%d).String() = %q, want %q", stage, got, want)
		}
	}
	if got := Stage(255).String(); got != "" {
		t.Fatalf("invalid Stage.String() = %q, want empty", got)
	}
	if StageCount.String() != "" {
		t.Fatal("StageCount should have empty String")
	}
}

func TestStopProgress(t *testing.T) {
	var p StopProgress
	if p.StageDone(StagePrecheck) {
		t.Fatal("zero StopProgress should have no completed stages")
	}
	if p.LastErrorStage() != "" {
		t.Fatal("zero StopProgress should have empty error stage")
	}
	p.MarkStageDone(StagePrecheck)
	p.MarkStageDone(StageCloseClients)
	if !p.StageDone(StagePrecheck) || !p.StageDone(StageCloseClients) {
		t.Fatal("marked stages should be done")
	}
	if p.StageDone(StageHeartbeat) {
		t.Fatal("unmarked stage should not be done")
	}
	p.SetLastErrorStage("closeClients")
	if got := p.LastErrorStage(); got != "closeClients" {
		t.Fatalf("LastErrorStage = %q", got)
	}
	p.ClearLastErrorStage()
	if got := p.LastErrorStage(); got != "" {
		t.Fatalf("LastErrorStage after clear = %q", got)
	}
	// 非法阶段不越界 panic，与 Stage.String 容错一致。
	if p.StageDone(StageCount) || p.StageDone(Stage(255)) {
		t.Fatal("invalid StageDone should return false")
	}
	p.MarkStageDone(StageCount)
	p.MarkStageDone(Stage(255))
	if p.StageDone(StageCount) || p.StageDone(Stage(255)) {
		t.Fatal("invalid MarkStageDone should be ignored")
	}
}
