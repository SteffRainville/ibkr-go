// A contract's regular trading hours, day by day, as IB publishes them in
// ContractDetails.LiquidHours. This is how a caller learns about holidays and
// early closes (the day after Thanksgiving, Christmas Eve: 13:00 Eastern)
// without keeping its own exchange calendar.
package ibkr

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
	_ "time/tzdata" // IB's zone ids must resolve on machines without a system zone database

	"github.com/scmhub/ibapi"
)

// ibZoneAliases maps the short zone ids older IB servers send in TimeZoneId to
// IANA zones. Go's own "EST" is fixed UTC−5, which would put every summer
// session an hour off.
var ibZoneAliases = map[string]string{
	"EST": "America/New_York", "EDT": "America/New_York", "EST5EDT": "America/New_York",
	"CST": "America/Chicago", "CDT": "America/Chicago", "CST6CDT": "America/Chicago",
	"MST": "America/Denver", "PST": "America/Los_Angeles", "PDT": "America/Los_Angeles",
}

// loadIBZone resolves an IB TimeZoneId, which may carry a description after
// the id ("EST (Eastern Standard Time)").
func loadIBZone(tzID string) (*time.Location, error) {
	id, _, _ := strings.Cut(strings.TrimSpace(tzID), " ")
	if alias, ok := ibZoneAliases[id]; ok {
		id = alias
	}
	return time.LoadLocation(id)
}

// SessionDay is one exchange day of a contract's regular (liquid) session.
type SessionDay struct {
	Date   string    // YYYYMMDD, in the exchange's own zone
	Closed bool      // IB lists the day as CLOSED (a holiday)
	Open   time.Time // first session start; zero when Closed
	Close  time.Time // last session end; zero when Closed
}

// ParseLiquidHours reads IB's LiquidHours/TradingHours string in zone tzID
// (ContractDetails.TimeZoneId, e.g. "US/Eastern"). IB has used two forms:
//
//	20261127:0930-20261127:1300;20261128:CLOSED   (current: dates on both ends)
//	20090507:0700-1830,1830-2330;20090508:CLOSED  (legacy: times only)
//
// A day split into several ranges (a lunch break, or the same date listed twice)
// is merged into one SessionDay: the earliest start to the latest end. The
// result is sorted by Date.
func ParseLiquidHours(hours, tzID string) ([]SessionDay, error) {
	loc, err := loadIBZone(tzID)
	if err != nil {
		return nil, fmt.Errorf("time zone %q: %w", tzID, err)
	}
	byDate := map[string]*SessionDay{}
	for part := range strings.SplitSeq(hours, ";") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		date, rest, ok := strings.Cut(part, ":")
		if !ok || len(date) != 8 {
			return nil, fmt.Errorf("malformed session %q", part)
		}
		day := byDate[date]
		if day == nil {
			day = &SessionDay{Date: date}
			byDate[date] = day
		}
		if rest == "CLOSED" {
			if day.Open.IsZero() {
				day.Closed = true
			}
			continue
		}
		for rng := range strings.SplitSeq(rest, ",") {
			a, b, ok := strings.Cut(rng, "-")
			if !ok {
				return nil, fmt.Errorf("malformed range %q in %q", rng, part)
			}
			open, err := sessionStamp(date, a, loc)
			if err != nil {
				return nil, err
			}
			end, err := sessionStamp(date, b, loc)
			if err != nil {
				return nil, err
			}
			day.Closed = false
			if day.Open.IsZero() || open.Before(day.Open) {
				day.Open = open
			}
			if end.After(day.Close) {
				day.Close = end
			}
		}
	}
	days := make([]SessionDay, 0, len(byDate))
	for _, d := range byDate {
		days = append(days, *d)
	}
	sort.Slice(days, func(i, j int) bool { return days[i].Date < days[j].Date })
	return days, nil
}

// sessionStamp reads one range end: "YYYYMMDD:HHMM" or a bare "HHMM" on date.
func sessionStamp(date, s string, loc *time.Location) (time.Time, error) {
	if d, hm, ok := strings.Cut(s, ":"); ok {
		date, s = d, hm
	}
	t, err := time.ParseInLocation("200601021504", date+s, loc)
	if err != nil {
		return time.Time{}, fmt.Errorf("malformed session time %q on %s", s, date)
	}
	return t, nil
}

// hoursTracker holds the in-flight RequestSessionHours calls, keyed by reqID.
type hoursTracker struct {
	mu   sync.Mutex
	reqs map[int64]*hoursReq
}

type hoursReq struct {
	details *ibapi.ContractDetails // the first match; the rest are ignored
	done    chan struct{}
}

// SessionHours is a contract's hours as IB lists them, typically about a week
// ahead, holidays and early closes included.
type SessionHours struct {
	Regular  []SessionDay // ContractDetails.LiquidHours: the regular session
	Extended []SessionDay // ContractDetails.TradingHours: pre- and post-market included
}

// RequestSessionHours asks IB for contract's regular and extended trading
// hours. Blocks until IB answers or ctx ends; an unknown contract is reported
// by IB as an error on the request, which surfaces here as ctx's deadline.
func (s *Session) RequestSessionHours(ctx context.Context, contract *ibapi.Contract) (SessionHours, error) {
	req := &hoursReq{done: make(chan struct{})}
	s.hours.mu.Lock()
	if s.hours.reqs == nil {
		s.hours.reqs = make(map[int64]*hoursReq)
	}
	reqID := s.nextReqID()
	s.hours.reqs[reqID] = req
	s.hours.mu.Unlock()

	s.client.ReqContractDetails(reqID, contract)

	select {
	case <-req.done:
	case <-ctx.Done():
		s.hours.mu.Lock()
		delete(s.hours.reqs, reqID)
		s.hours.mu.Unlock()
		return SessionHours{}, ctx.Err()
	}
	if req.details == nil {
		return SessionHours{}, fmt.Errorf("no contract details for %s %s", contract.Symbol, contract.SecType)
	}
	regular, err := ParseLiquidHours(req.details.LiquidHours, req.details.TimeZoneID)
	if err != nil {
		return SessionHours{}, fmt.Errorf("liquid hours: %w", err)
	}
	extended, err := ParseLiquidHours(req.details.TradingHours, req.details.TimeZoneID)
	if err != nil {
		return SessionHours{}, fmt.Errorf("trading hours: %w", err)
	}
	return SessionHours{Regular: regular, Extended: extended}, nil
}

// handleHoursContractDetails keeps the first match for a RequestSessionHours
// request; reports whether reqID was one.
func (s *Session) handleHoursContractDetails(reqID int64, cd *ibapi.ContractDetails) bool {
	s.hours.mu.Lock()
	defer s.hours.mu.Unlock()
	req, ok := s.hours.reqs[reqID]
	if ok && req.details == nil && cd != nil {
		c := *cd
		req.details = &c
	}
	return ok
}

// handleHoursContractDetailsEnd completes a RequestSessionHours request.
func (s *Session) handleHoursContractDetailsEnd(reqID int64) bool {
	s.hours.mu.Lock()
	req, ok := s.hours.reqs[reqID]
	delete(s.hours.reqs, reqID)
	s.hours.mu.Unlock()
	if ok {
		close(req.done)
	}
	return ok
}
