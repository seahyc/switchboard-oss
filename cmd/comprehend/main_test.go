package main

import (
	"flag"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func parseSmart(t *testing.T, args ...string) smartFlags {
	t.Helper()
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	smart := addSmartFlags(fs)
	if err := fs.Parse(args); err != nil {
		t.Fatal(err)
	}
	return smart
}

func clearSmartEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{"COMPREHEND_SMART_URL", "COMPREHEND_SMART_MODEL", "COMPREHEND_SMART_API_KEY", "COMPREHEND_SMART_API_KEY_FILE"} {
		t.Setenv(name, "")
	}
}

// Message text must not leave the machine unless the operator names an endpoint.
func TestSmartPassIsOffByDefault(t *testing.T) {
	clearSmartEnv(t)
	client, err := parseSmart(t).client()
	if err != nil || client != nil {
		t.Fatalf("smart pass must be off with no configuration, got client=%v err=%v", client, err)
	}
}

func TestSmartPassNeedsBothEndpointAndModel(t *testing.T) {
	clearSmartEnv(t)
	if _, err := parseSmart(t, "--smart-url", "http://127.0.0.1:9").client(); err == nil {
		t.Fatal("an endpoint without a model must be rejected")
	}
	if _, err := parseSmart(t, "--smart-model", "some-model").client(); err == nil {
		t.Fatal("a model without an endpoint must be rejected")
	}
	client, err := parseSmart(t, "--smart-url", "http://127.0.0.1:9", "--smart-model", "some-model").client()
	if err != nil || client == nil {
		t.Fatalf("endpoint and model together enable the pass, got client=%v err=%v", client, err)
	}
	client, err = parseSmart(t, "--smart-url", "http://127.0.0.1:9", "--smart-model", "some-model", "--no-smart").client()
	if err != nil || client != nil {
		t.Fatalf("--no-smart wins, got client=%v err=%v", client, err)
	}
}

func TestSmartPassReadsEnvironmentAndLegacyFlag(t *testing.T) {
	clearSmartEnv(t)
	t.Setenv("COMPREHEND_SMART_URL", "http://127.0.0.1:9")
	t.Setenv("COMPREHEND_SMART_MODEL", "some-model")
	if client, err := parseSmart(t).client(); err != nil || client == nil {
		t.Fatalf("environment must enable the pass, got client=%v err=%v", client, err)
	}

	clearSmartEnv(t)
	t.Setenv("COMPREHEND_SMART_MODEL", "some-model")
	if client, err := parseSmart(t, "--chatmock-url", "http://127.0.0.1:9").client(); err != nil || client == nil {
		t.Fatalf("the deprecated flag still names the endpoint, got client=%v err=%v", client, err)
	}
}

func TestSmartAPIKeyComesFromFileOrEnvironment(t *testing.T) {
	clearSmartEnv(t)
	if key, err := smartAPIKey(); err != nil || key != "" {
		t.Fatalf("no key by default, got %q err=%v", key, err)
	}

	t.Setenv("COMPREHEND_SMART_API_KEY", "from-env")
	if key, _ := smartAPIKey(); key != "from-env" {
		t.Fatalf("got %q", key)
	}

	path := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(path, []byte("from-file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("COMPREHEND_SMART_API_KEY_FILE", path)
	if key, err := smartAPIKey(); err != nil || key != "from-file" {
		t.Fatalf("the file wins over the variable, got %q err=%v", key, err)
	}

	t.Setenv("COMPREHEND_SMART_API_KEY_FILE", filepath.Join(t.TempDir(), "missing"))
	if _, err := smartAPIKey(); err == nil {
		t.Fatal("a named key file that cannot be read must be an error")
	}
}

func TestDefaultDatabasesSitInTheStateDirectory(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	want := filepath.Join(home, ".switchboard")
	for _, path := range []string{defaultDB(), defaultCDB()} {
		if !strings.HasPrefix(path, want+string(filepath.Separator)) {
			t.Fatalf("%s is not under %s", path, want)
		}
	}
}
