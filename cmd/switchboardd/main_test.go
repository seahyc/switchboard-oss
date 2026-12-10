package main

import (
	"flag"
	"strings"
	"testing"
)

func testFlags() (*flag.FlagSet, *string, *int, *bool) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	hash := fs.String("telegram-app-hash", "", "")
	rate := fs.Int("outbound-rate-per-min", 20, "")
	gmail := fs.Bool("gmail", false, "")
	fs.Bool("version", false, "")
	fs.String("meta-token", "", "")
	return fs, hash, rate, gmail
}

func lookupFrom(env map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) { v, ok := env[name]; return v, ok }
}

func TestEnvName(t *testing.T) {
	if got := envName("telegram-app-hash"); got != "SWITCHBOARD_TELEGRAM_APP_HASH" {
		t.Fatalf("envName = %q", got)
	}
}

func TestEnvironmentFillsUnsetFlags(t *testing.T) {
	fs, hash, rate, gmail := testFlags()
	if err := fs.Parse(nil); err != nil {
		t.Fatal(err)
	}
	err := applyEnvDefaults(fs, lookupFrom(map[string]string{
		"SWITCHBOARD_TELEGRAM_APP_HASH":     "from-env",
		"SWITCHBOARD_OUTBOUND_RATE_PER_MIN": "5",
		"SWITCHBOARD_GMAIL":                 "true",
		"SWITCHBOARD_VERSION":               "true", // never taken from the environment
	}))
	if err != nil {
		t.Fatal(err)
	}
	if *hash != "from-env" || *rate != 5 || !*gmail {
		t.Fatalf("hash=%q rate=%d gmail=%v", *hash, *rate, *gmail)
	}
	if fs.Lookup("version").Value.String() != "false" {
		t.Fatal("-version must not be set from the environment")
	}
}

func TestCommandLineWinsOverEnvironment(t *testing.T) {
	fs, hash, rate, _ := testFlags()
	if err := fs.Parse([]string{"-telegram-app-hash", "from-flag", "-outbound-rate-per-min", "0"}); err != nil {
		t.Fatal(err)
	}
	err := applyEnvDefaults(fs, lookupFrom(map[string]string{
		"SWITCHBOARD_TELEGRAM_APP_HASH":     "from-env",
		"SWITCHBOARD_OUTBOUND_RATE_PER_MIN": "5",
	}))
	if err != nil || *hash != "from-flag" || *rate != 0 {
		t.Fatalf("err=%v hash=%q rate=%d", err, *hash, *rate)
	}
}

func TestEmptyEnvironmentValueIsIgnored(t *testing.T) {
	fs, _, rate, _ := testFlags()
	_ = fs.Parse(nil)
	if err := applyEnvDefaults(fs, lookupFrom(map[string]string{"SWITCHBOARD_OUTBOUND_RATE_PER_MIN": ""})); err != nil || *rate != 20 {
		t.Fatalf("err=%v rate=%d", err, *rate)
	}
}

func TestInvalidEnvironmentValueIsReportedByName(t *testing.T) {
	fs, _, _, _ := testFlags()
	_ = fs.Parse(nil)
	err := applyEnvDefaults(fs, lookupFrom(map[string]string{"SWITCHBOARD_OUTBOUND_RATE_PER_MIN": "lots"}))
	if err == nil || !strings.Contains(err.Error(), "SWITCHBOARD_OUTBOUND_RATE_PER_MIN") {
		t.Fatalf("err=%v", err)
	}
}

func TestCommandLineSecretsAreDetected(t *testing.T) {
	fs, _, _, _ := testFlags()
	_ = fs.Parse([]string{"-telegram-app-hash", "s3cret", "-gmail"})
	got := commandLineSecrets(fs)
	if len(got) != 1 || got[0] != "telegram-app-hash" {
		t.Fatalf("got %v", got)
	}
	// main checks for command-line secrets before it applies the environment,
	// so a credential that will come from the environment is not reported.
	fs, _, _, _ = testFlags()
	_ = fs.Parse(nil)
	if got := commandLineSecrets(fs); len(got) != 0 {
		t.Fatalf("nothing was given on the command line, got %v", got)
	}
	_ = applyEnvDefaults(fs, lookupFrom(map[string]string{"SWITCHBOARD_META_TOKEN": "s3cret"}))
	if fs.Lookup("meta-token").Value.String() != "s3cret" {
		t.Fatal("credential was not taken from the environment")
	}
}
