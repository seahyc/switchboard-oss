package daemon

import "testing"

func TestEnvEnabled(t *testing.T) {
	const name = "SWITCHBOARD_TEST_OPT_IN"
	for value, want := range map[string]bool{
		"": false, "0": false, "false": false, "No": false, " off ": false,
		"1": true, "true": true, "yes": true, "on": true, "enabled": true,
	} {
		t.Setenv(name, value)
		if got := envEnabled(name); got != want {
			t.Errorf("%q: got %v, want %v", value, got, want)
		}
	}
}
