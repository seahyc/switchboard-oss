// Package extract turns attachments and linked documents into searchable text.
//
// Files come from other people and are treated as hostile. Every parser runs in
// a separate process inside a bubblewrap sandbox: no network, no view of the
// home directory or the archive, a read-only system, the one input file
// read-only, a small private /tmp, all capabilities dropped, memory, file size
// and CPU time limited, and killed at a deadline. The daemon only reads the
// text a parser prints, capped in size. The text itself is data: nothing here
// interprets it.
package extract

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"syscall"
	"time"
)

// Sandbox runs one command over one input file, confined.
type Sandbox struct {
	// Wrap is put in front of the whole command line, to lower its priority and
	// place it in a resource-capped group, e.g.
	//   systemd-run --user --quiet --scope --collect --slice=X.slice -- nice -n 19 ionice -c 3
	Wrap []string
	// Bwrap is the bubblewrap binary. Required: without it nothing runs.
	Bwrap string
	// Prlimit is util-linux prlimit, used to set resource limits. Optional.
	Prlimit string
	// Helper is this program's own executable, mounted at /sbx/helper so the Go
	// parsers (office documents, text, HTML) run sandboxed as well.
	Helper string
	// ToolsDir, if set, is mounted read-only at /tools (whisper.cpp and models).
	ToolsDir string
	// MemBytes caps the address space; CPUSeconds caps CPU time.
	MemBytes   int64
	CPUSeconds int
	// TmpBytes caps the private /tmp.
	TmpBytes int64
	// MaxOutput caps the text read back.
	MaxOutput int
}

// ErrNoSandbox means bubblewrap is not available, so nothing is extracted.
var ErrNoSandbox = errors.New("extract: bubblewrap (bwrap) not found; refusing to parse files unsandboxed")

// Input is where the input file appears inside the sandbox.
const Input = "/in/f"

// Run runs argv over input inside the sandbox and returns what it printed,
// truncated to MaxOutput. env adds variables (the environment is otherwise empty).
func (s *Sandbox) Run(ctx context.Context, input string, timeout time.Duration, env map[string]string, argv ...string) (out []byte, truncated bool, err error) {
	return s.run(ctx, map[string]string{Input: input}, timeout, env, argv...)
}

// InputN is where the n-th input of RunMany appears inside the sandbox.
func InputN(n int) string { return "/in/" + strconv.Itoa(n) }

// RunMany is Run over several inputs, at /in/0, /in/1, ... (InputN).
func (s *Sandbox) RunMany(ctx context.Context, inputs []string, timeout time.Duration, env map[string]string, argv ...string) (out []byte, truncated bool, err error) {
	binds := make(map[string]string, len(inputs))
	for i, in := range inputs {
		binds[InputN(i)] = in
	}
	return s.run(ctx, binds, timeout, env, argv...)
}

func (s *Sandbox) run(ctx context.Context, inputs map[string]string, timeout time.Duration, env map[string]string, argv ...string) (out []byte, truncated bool, err error) {
	if s.Bwrap == "" {
		return nil, false, ErrNoSandbox
	}
	if len(inputs) == 0 {
		return nil, false, fmt.Errorf("extract: no input")
	}
	binds := make(map[string]string, len(inputs))
	for dst, in := range inputs {
		abs, err := filepath.Abs(in)
		if err != nil {
			return nil, false, err
		}
		if st, err := os.Stat(abs); err != nil || !st.Mode().IsRegular() {
			return nil, false, fmt.Errorf("extract: input is not a regular file")
		}
		binds[dst] = abs
	}
	cmdline := append([]string{}, s.Wrap...)
	if s.Prlimit != "" {
		cmdline = append(cmdline, s.Prlimit)
		if s.MemBytes > 0 {
			cmdline = append(cmdline, "--as="+strconv.FormatInt(s.MemBytes, 10))
		}
		if s.CPUSeconds > 0 {
			cmdline = append(cmdline, "--cpu="+strconv.Itoa(s.CPUSeconds))
		}
		fsize := s.TmpBytes
		if fsize <= 0 {
			fsize = 512 << 20
		}
		cmdline = append(cmdline, "--fsize="+strconv.FormatInt(fsize, 10), "--nofile=256", "--core=0", "--")
	}
	cmdline = append(cmdline, s.Bwrap)
	cmdline = append(cmdline, s.bwrapArgs(binds, env)...)
	cmdline = append(cmdline, "--")
	cmdline = append(cmdline, argv...)

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, cmdline[0], cmdline[1:]...)
	cmd.Env = []string{"PATH=/usr/bin:/bin"}
	if v := os.Getenv("XDG_RUNTIME_DIR"); v != "" {
		cmd.Env = append(cmd.Env, "XDG_RUNTIME_DIR="+v) // systemd-run --user needs it
	}
	if v := os.Getenv("DBUS_SESSION_BUS_ADDRESS"); v != "" {
		cmd.Env = append(cmd.Env, "DBUS_SESSION_BUS_ADDRESS="+v)
	}
	cmd.Dir = "/"
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 5 * time.Second
	max := s.MaxOutput
	if max <= 0 {
		max = 1 << 20
	}
	stdout := &capped{max: max}
	stderr := &capped{max: 2048}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	runErr := cmd.Run()
	if ctx.Err() == context.DeadlineExceeded {
		return stdout.Bytes(), stdout.over, fmt.Errorf("extract: timed out after %s", timeout)
	}
	if runErr != nil {
		msg := bytes.TrimSpace(stderr.Bytes())
		if len(msg) > 300 {
			msg = msg[len(msg)-300:]
		}
		return stdout.Bytes(), stdout.over, fmt.Errorf("extract: %v: %s", runErr, msg)
	}
	return stdout.Bytes(), stdout.over, nil
}

func (s *Sandbox) bwrapArgs(inputs map[string]string, env map[string]string) []string {
	a := []string{
		"--unshare-all", // network, ipc, pid, uts, user, cgroup
		"--die-with-parent",
		"--new-session",
		"--clearenv",
		"--setenv", "PATH", "/usr/bin:/bin",
		"--setenv", "HOME", "/tmp",
		"--setenv", "LANG", "C.UTF-8",
		"--setenv", "OMP_THREAD_LIMIT", "1",
		"--ro-bind", "/usr", "/usr",
		"--symlink", "usr/bin", "/bin",
		"--symlink", "usr/sbin", "/sbin",
		"--symlink", "usr/lib", "/lib",
		"--ro-bind-try", "/etc/ld.so.cache", "/etc/ld.so.cache",
		"--ro-bind-try", "/etc/alternatives", "/etc/alternatives",
		"--proc", "/proc",
		"--dev", "/dev",
	}
	if _, err := os.Lstat("/lib64"); err == nil {
		a = append(a, "--symlink", "usr/lib64", "/lib64")
	}
	tmp := s.TmpBytes
	if tmp <= 0 {
		tmp = 512 << 20
	}
	a = append(a, "--size", strconv.FormatInt(tmp, 10), "--tmpfs", "/tmp")
	dsts := make([]string, 0, len(inputs))
	for dst := range inputs {
		dsts = append(dsts, dst)
	}
	sort.Strings(dsts)
	for _, dst := range dsts {
		a = append(a, "--ro-bind", inputs[dst], dst)
	}
	if s.Helper != "" {
		h, _ := filepath.Abs(s.Helper)
		a = append(a, "--ro-bind", h, "/sbx/helper")
	}
	if s.ToolsDir != "" {
		a = append(a, "--ro-bind-try", s.ToolsDir, "/tools")
	}
	for k, v := range env {
		a = append(a, "--setenv", k, v)
	}
	a = append(a, "--cap-drop", "ALL", "--chdir", "/tmp")
	return a
}

// capped keeps the first max bytes written and drops the rest. It must not
// expose ReadFrom (as an embedded bytes.Buffer would), or io.Copy would bypass
// Write and the cap.
type capped struct {
	buf  bytes.Buffer
	max  int
	over bool
}

func (c *capped) Write(p []byte) (int, error) {
	room := c.max - c.buf.Len()
	if room <= 0 {
		c.over = c.over || len(p) > 0
		return len(p), nil
	}
	if len(p) > room {
		c.buf.Write(p[:room])
		c.over = true
		return len(p), nil
	}
	return c.buf.Write(p)
}

func (c *capped) Bytes() []byte { return c.buf.Bytes() }

// LookTools fills in Bwrap and Prlimit from PATH when unset.
func (s *Sandbox) LookTools() {
	if s.Bwrap == "" {
		if p, err := exec.LookPath("bwrap"); err == nil {
			s.Bwrap = p
		}
	}
	if s.Prlimit == "" {
		if p, err := exec.LookPath("prlimit"); err == nil {
			s.Prlimit = p
		}
	}
}
