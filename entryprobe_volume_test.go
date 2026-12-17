package ibkr

import (
	"testing"

	"github.com/scmhub/ibapi"
)

// TestEntryProbeCarriesVolumeAndOpenInterest: the winner's day volume and open
// interest, delivered as size ticks on its probe line, ride out on the entry
// quote. A put takes its open interest from tick 28 only — tick 27 is a
// call's — and a value IB never sent stays unknown rather than 0.
func TestEntryProbeCarriesVolumeAndOpenInterest(t *testing.T) {
	s := NewSession(Options{}, nil, nil)
	put := readyCandidate(735, -0.41, 6.5, 6.6)
	put.reqID = 7801
	quiet := readyCandidate(730, -0.30, 4, 4.1)
	quiet.reqID = 7802
	s.optChain.mu.Lock()
	s.optChain.deltaCands[put.reqID] = put
	s.optChain.deltaCands[quiet.reqID] = quiet
	s.optChain.mu.Unlock()

	s.TickSize(put.reqID, ibapi.VOLUME, ibapi.StringToDecimal("1250"))
	s.TickSize(put.reqID, ibapi.OPTION_CALL_OPEN_INTEREST, ibapi.StringToDecimal("0"))
	s.TickSize(put.reqID, ibapi.OPTION_PUT_OPEN_INTEREST, ibapi.StringToDecimal("8400"))

	sel := selector{id: 1, symbol: "SPY", right: "put", targetDelta: 0.40}
	q, res := s.resolveDeltaCandidates(sel, []*deltaCandidate{quiet, put})
	if !res.OK || q.Strike != 735 {
		t.Fatalf("resolved (%+v, %+v), want strike 735", q, res)
	}
	if !q.HasVolume || q.Volume != 1250 {
		t.Errorf("volume = %d (known %v), want 1250", q.Volume, q.HasVolume)
	}
	if !q.HasOpenInterest || q.OpenInterest != 8400 {
		t.Errorf("open interest = %d (known %v), want 8400 from the put tick", q.OpenInterest, q.HasOpenInterest)
	}

	sel.targetDelta = 0.30
	q, _ = s.resolveDeltaCandidates(sel, []*deltaCandidate{quiet})
	if q.HasVolume || q.HasOpenInterest {
		t.Errorf("a candidate IB sent no size ticks for reads as known: %+v", q)
	}
}
