package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Separately enabled so this deliberately red regression does not prevent the
// main CI from building the images needed for the other review tests.
func TestReviewScalerDoesNotGrowBeyondAssignedPartitions(t *testing.T) {
	if os.Getenv("STREAMS_PR12_REVIEW") != "1" {
		t.Skip("run in the independent PR12 review job")
	}
	f := newRebalanceFixture(t, true)
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	for range 3 { // two input partitions; there must already be one standby
		cl, err := kgo.NewClient(kgo.SeedBrokers(f.config.inputHost),
			kgo.ConsumeTopics(f.config.inputTopic), kgo.ConsumerGroup(f.config.group),
			kgo.Balancers(kgo.RangeBalancer()), kgo.DisableAutoCommit())
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			for ctx.Err() == nil {
				cl.PollRecords(ctx, 10)
			}
		}()
		t.Cleanup(func() { cancel(); <-done; cl.Close() })
	}
	info := f.members(t, 3)
	if info.NumAssigned() != 2 {
		t.Fatalf("TEST SETUP: want exactly two assigned partitions: %+v", info)
	}
	for i := 0; i < 20; i++ {
		f.send(t, 0, fmt.Sprintf("backlog-%d", i))
	}
	state, err := readScalerGroupState(f.ctx, f.sender, f.config.group, []string{f.config.inputTopic})
	if err != nil || !state.stable || state.members != 3 || state.lag != 20 {
		t.Fatalf("TEST SETUP: expected stable 3-member group with lag=20: %+v, %v", state, err)
	}
	// Capture the real form the Go worker sends, rather than inventing a
	// field the current protocol does not have.
	forms := make(chan map[string]string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		form := make(map[string]string)
		for key := range r.PostForm {
			form[key] = r.PostForm.Get(key)
		}
		forms <- form
		io.WriteString(w, `{"batchSize":1}`)
	}))
	defer server.Close()
	c := f.config
	c.scalerHost = strings.TrimPrefix(server.URL, "http://")
	c.minThreads, c.maxThreads = 1, 10
	m := newMetrics(c, time.Now())
	m.assigned(true)
	m.recordLag(m.assignmentEpoch.Load(), state.lag, 1)
	m.updateScalerWithGroup(f.ctx, func(context.Context) (scalerGroupState, error) { return state, nil })
	var form map[string]string
	select {
	case form = <-forms:
	default:
		t.Fatal("TEST SETUP: scaler form not sent")
	}
	if form["groupLag"] != "20" || form["groupMembers"] != "3" || form["groupStable"] != "1" {
		t.Fatalf("TEST SETUP: unexpected group report: %v", form)
	}
	// Add exactly the Kubernetes and metrics-storage state Scaler::check
	// supplies. Execute the unmodified PHP decision implementation.
	payload, err := json.Marshal(form)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(f.ctx, "php", "-r", `require '../../docker/scaler/decision.php';
$in = json_decode(stream_get_contents(STDIN), true, 512, JSON_THROW_ON_ERROR);
$in['ownLag'] = $in['lag'];
$in['groupStable'] = (int)$in['groupStable'] === 1;
$in['docsPerSecond'] = 1;
$in['threads'] = 3;
$in['readyReplicas'] = 3;
$in['rolloutInProgress'] = false;
$in['maxQueryProcessingTime'] = 10;
echo json_encode(ScalingDecision::decide($in), JSON_THROW_ON_ERROR);`)
	cmd.Stdin = bytes.NewReader(payload)
	raw, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("TEST SETUP: PHP scaler decision: %v: %s", err, raw)
	}
	var decision struct{ Scale, Reason string }
	if err := json.Unmarshal(raw, &decision); err != nil {
		t.Fatalf("TEST SETUP: invalid decision %s: %v", raw, err)
	}
	if decision.Scale == "up" {
		t.Fatalf("REGRESSION: scaler asks for a fourth worker with only two Kafka partitions and one standby already present; form=%v decision=%s", form, raw)
	}
}
