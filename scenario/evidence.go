package scenario

import (
	"context"
	"errors"
	"strings"

	"github.com/leo/midbox/internal/services/smtp"
)

// Observe the engines after every delivery instead of trusting the response
// body. Equal totals can still mean two E17 messages and no E18 message.
func exercise(ctx context.Context, c *Check, runID, url string, d Dependencies, box *smtp.Service) error {
	ids := [2]string{"E17", "E18"}
	if c.Name == "retry" {
		ids[1] = "E17"
	}
	for i, id := range ids {
		drop := c.Name == "retry" && i == 0
		if err := deliver(ctx, runID, url, id, drop); err != nil {
			return err
		}
		c.Actual.CallbackAttempts++
		records, err := d.integer(ctx, "DBSIZE")
		if err != nil {
			return errors.New("unable to observe completed records")
		}
		total, messages, err := recipients(ctx, box)
		if err != nil {
			return err
		}
		delta := records - c.Actual.CompletedJobs
		sent := total - c.Actual.CapturedEmails
		if delta < 0 || delta > 1 || sent < 0 {
			return errors.New("inconsistent fixture evidence")
		}
		c.Events = append(c.Events,
			Event{ID: id, Step: "callback", Count: 1},
			Event{ID: id, Step: "completed", Count: delta},
			Event{ID: id, Step: "email", Count: sent},
		)
		if drop {
			c.Events = append(c.Events, Event{ID: id, Step: "response_lost", Count: 1})
		}
		c.Actual.CompletedJobs = records
		c.Actual.CapturedEmails = total
		expected := 1
		if id == "E18" {
			expected = 2
		}
		for _, event := range ids[:expected] {
			exists, err := d.integer(ctx, "EXISTS completed:"+event)
			if err != nil {
				return errors.New("unable to verify event ownership")
			}
			c.Ownership = append(c.Ownership, Observation{i + 1, event, exists == 1, messages[event]})
		}
	}
	c.Passed = c.matches()
	return nil
}

func (c Check) matches() bool {
	if c.Actual != c.Expected || len(c.Ownership) == 0 {
		return false
	}
	// Ownership at the end cannot establish *when* a side effect happened.
	// A handler must not send both control emails during the first callback.
	attempt := 0
	for _, event := range c.Events {
		switch event.Step {
		case "callback":
			attempt++
		case "completed", "email":
			want := 1
			if c.Name == "retry" && attempt == 2 {
				want = 0
			}
			if event.Count != want {
				return false
			}
		}
	}
	for _, obs := range c.Ownership {
		if !obs.Completed || obs.Emails != 1 {
			return false
		}
	}
	return true
}

// Only return recipient counts. Never retain envelope addresses, message
// bodies or arbitrary headers in the report.
func recipients(ctx context.Context, box *smtp.Service) (int, map[string]int, error) {
	result, err := box.Inspect(ctx, "messages", map[string]any{"limit": 10})
	if err != nil {
		return 0, nil, errors.New("SMTP observation unavailable")
	}
	page, _ := result.(map[string]any)
	items, ok := page["messages"].([]smtp.MessageSummary)
	if !ok || len(items) != page["total"] {
		return 0, nil, errors.New("incomplete SMTP observation")
	}
	seen := make(map[string]int)
	for _, item := range items {
		if len(item.EnvelopeTo) == 1 {
			for _, id := range []string{"E17", "E18"} {
				if strings.EqualFold(item.EnvelopeTo[0], id+"@scenario.invalid") {
					seen[id]++
				}
			}
		}
	}
	return len(items), seen, nil
}
