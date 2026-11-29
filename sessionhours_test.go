package ibkr

import (
	"testing"
	"time"
)

func TestParseLiquidHours_CurrentFormat(t *testing.T) {
	// Thanksgiving week 2026 as IB lists it for a US stock.
	days, err := ParseLiquidHours(
		"20261125:0930-20261125:1600;20261126:CLOSED;20261127:0930-20261127:1300;20261128:CLOSED",
		"US/Eastern")
	if err != nil {
		t.Fatal(err)
	}
	if len(days) != 4 {
		t.Fatalf("got %d days, want 4: %+v", len(days), days)
	}
	ny, _ := time.LoadLocation("America/New_York")
	if d := days[0]; d.Date != "20261125" || d.Closed || !d.Close.Equal(time.Date(2026, 11, 25, 16, 0, 0, 0, ny)) {
		t.Errorf("Wednesday = %+v", d)
	}
	if d := days[1]; d.Date != "20261126" || !d.Closed {
		t.Errorf("Thanksgiving = %+v, want CLOSED", d)
	}
	if d := days[2]; !d.Open.Equal(time.Date(2026, 11, 27, 9, 30, 0, 0, ny)) || !d.Close.Equal(time.Date(2026, 11, 27, 13, 0, 0, 0, ny)) {
		t.Errorf("Black Friday = %+v, want 09:30–13:00 Eastern", d)
	}
}

func TestParseLiquidHours_LegacyAndSplitRanges(t *testing.T) {
	days, err := ParseLiquidHours("20090507:0700-1200,1300-1830;20090507:1830-2330;20090508:CLOSED", "EST (Eastern Standard Time)")
	if err != nil {
		t.Fatal(err)
	}
	if len(days) != 2 {
		t.Fatalf("got %d days, want 2: %+v", len(days), days)
	}
	if got := days[0].Open.Format("15:04") + "-" + days[0].Close.Format("15:04"); got != "07:00-23:30" {
		t.Errorf("merged day = %s, want 07:00-23:30", got)
	}
	// EST must resolve to the DST-aware zone: 07:00 in May is UTC−4.
	if _, off := days[0].Open.Zone(); off != -4*3600 {
		t.Errorf("EST offset in May = %d, want −4h (America/New_York, not fixed EST)", off)
	}
}

func TestParseLiquidHours_Malformed(t *testing.T) {
	for _, s := range []string{"2026112:0930-1600", "20261127:0930", "20261127:09x0-1600"} {
		if _, err := ParseLiquidHours(s, "US/Eastern"); err == nil {
			t.Errorf("%q: no error", s)
		}
	}
	if _, err := ParseLiquidHours("20261127:0930-1600", "Nowhere/Land"); err == nil {
		t.Error("unknown zone: no error")
	}
}
