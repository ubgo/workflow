package cronext

import (
	"errors"
	"testing"

	"github.com/ubgo/workflow/cron"
)

func TestDescribe(t *testing.T) {
	cases := []struct{ expr, want string }{
		{"0 0 L * *", "At 00:00, on the last day of the month"},
		{"0 0 L-2 * *", "At 00:00, 2 days before the last day of the month"},
		{"0 0 15W * *", "At 00:00, on the weekday nearest day 15 of the month"},
		{"0 0 LW * *", "At 00:00, on the last weekday of the month"},
		{"0 0 1,L * *", "At 00:00, on day 1 of the month and on the last day of the month"},
		{"0 9 * * MON#1", "At 09:00, on the first Monday of the month"},
		{"0 9 * * FRIL", "At 09:00, on the last Friday of the month"},
		{"0 0 L * FRI", "At 00:00, on the last day of the month or on Friday"},
		{"0 0 15W 3-5 *", "At 00:00, on the weekday nearest day 15 of the month, March through May"},
		{"0 9 * * MON-FRI", "At 09:00, Monday through Friday"},
		{"@weekly", "At 00:00, only on Sunday"},
	}
	for _, c := range cases {
		got, err := Describe(c.expr)
		if err != nil || got != c.want {
			t.Errorf("Describe(%q) = %q, %v; want %q", c.expr, got, err, c.want)
		}
	}
}

func TestDescribeSeconds(t *testing.T) {
	cases := []struct{ expr, want string }{
		{"*/10 * * * * *", "Every 10 seconds"},
		{"30 0 9 * * MON-FRI", "At 09:00:30, Monday through Friday"},
		{"0 */5 * * * *", "Every 5 minutes"},
		{"30 */5 * * * *", "At second 30, every 5 minutes"},
		{"*/10 0 9 * * *", "Every 10 seconds, during 09:00"},
		{"0 0 9 * * *", "At 09:00"},
		{"15,45 * * * * *", "At seconds 15 and 45"},
		{"@every 10s", "Every 10 seconds"},
		{"@daily", "At 00:00"},
	}
	for _, c := range cases {
		got, err := DescribeSeconds(c.expr)
		if err != nil || got != c.want {
			t.Errorf("DescribeSeconds(%q) = %q, %v; want %q", c.expr, got, err, c.want)
		}
	}
}

func TestDescribeErrors(t *testing.T) {
	var pe *cron.ParseError
	for _, expr := range []string{"", "60 * * * *", "* * * *", "@nope", "0 0 L-40 * *"} {
		if _, err := Describe(expr); !errors.As(err, &pe) {
			t.Errorf("Describe(%q) = %v, want *ParseError", expr, err)
		}
	}
	if _, err := DescribeSeconds("0 9 * * *"); !errors.As(err, &pe) {
		t.Errorf("DescribeSeconds of five fields = %v, want *ParseError", err)
	}
}
