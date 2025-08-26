package logkit

import "testing"

func TestLevelString(t *testing.T) {
	cases := []struct {
		in   Level
		want string
	}{
		{Trace, "TRACE"},
		{Debug, "DEBUG"},
		{Info, "INFO"},
		{Warn, "WARN"},
		{Error, "ERROR"},
		{Fatal, "FATAL"},
		{Panic, "PANIC"},
	}
	for _, c := range cases {
		if got := c.in.String(); got != c.want {
			t.Fatalf("Level(%v).String()=%q, want %q", int(c.in), got, c.want)
		}
	}
}
