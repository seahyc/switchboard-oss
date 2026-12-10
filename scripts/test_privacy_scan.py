"""Tests for privacy-scan.py.

Every value that should be reported is assembled from pieces at run time, so
this file itself stays clean under the scanner it tests. None of them belongs
to anyone: the phone numbers use the unassigned +999 country code and the
identifiers are made up.
"""
import contextlib
import importlib.util
import io
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).with_name("privacy-scan.py")
SPEC = importlib.util.spec_from_file_location("privacy_scan", SCRIPT)
privacy_scan = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = privacy_scan  # dataclasses look the module up by name
SPEC.loader.exec_module(privacy_scan)

AT = "@"
REAL_LOOKING_EMAIL = "pat.doe" + AT + "mail" + ".fr"
REAL_LOOKING_PHONE = "+" + "999" + "2048" + "1937"
REAL_LOOKING_HEX = "9f3c1a7b" + "5d2e8046" + "b1c7a3e9" + "0d4f6a28"
OVERLAY_ADDRESS = ".".join(["100", "101", "102", "103"])
HOME_PATH = "/" + "home" + "/" + "patdoe" + "/project"


def rules(line, deny=()):
    return sorted({rule for rule, _ in privacy_scan.scan_line(line, list(deny))})


class LineRuleTests(unittest.TestCase):
    def test_reports_real_looking_values(self):
        cases = {
            "contact " + REAL_LOOKING_EMAIL: "email",
            "call " + REAL_LOOKING_PHONE + " today": "phone-e164",
            "jid " + REAL_LOOKING_PHONE[1:] + AT + "s.whatsapp.net": "whatsapp-jid",
            "chat telegram:user:" + "731" + "902" + "846": "telegram-id",
            "open_id ou_" + REAL_LOOKING_HEX: "lark-id",
            "message om_x" + REAL_LOOKING_HEX[:20]: "lark-id",
            "ssh " + OVERLAY_ADDRESS: "ipv4",
            "host box.tailnet-name." + "ts" + ".net": "private-hostname",
            "see " + HOME_PATH: "home-path",
            "token gh" + "p_" + "a1B2c3D4e5" * 4: "credential",
        }
        for line, rule in cases.items():
            with self.subTest(rule=rule):
                self.assertIn(rule, rules(line))

    def test_accepts_synthetic_values(self):
        clean = [
            "contact alice@example.com and bob@team.example.org",
            "Co-Authored-By: Someone <1234+someone@users.noreply.github.com>",
            "call +15555550123 or +14155550100",
            "jid 15555550123@s.whatsapp.net",
            "chat telegram:user:100000002",
            "open_id ou_00000000000000000000000000000001",
            "listen on 127.0.0.1:7777, documented as 192.0.2.10 and 203.0.113.7",
            "the overlay range is 100.64.0.0/10",
            "User-Agent: Chrome/126.0.0.0",
            "paths such as /home/user/.switchboard and /Users/you/Library",
            "go install module" + AT + "latest",
        ]
        for line in clean:
            with self.subTest(line=line):
                self.assertEqual(rules(line), [])

    def test_allow_marker_exempts_one_rule_on_one_line(self):
        line = "contact " + REAL_LOOKING_EMAIL + " at " + OVERLAY_ADDRESS + "  # privacy-scan: allow email"
        self.assertEqual(rules(line), ["ipv4"])

    def test_deny_list_matches_literals_without_regard_to_case(self):
        self.assertEqual(rules("Thanks to Zed Fakename for the report", deny=["zed fakename"]), ["deny-list"])
        self.assertEqual(rules("Thanks to everyone", deny=["zed fakename"]), [])

    def test_binaries_are_only_accepted_as_small_assets(self):
        self.assertEqual(privacy_scan.binary_finding("x", "comprehend", 15_000_000).rule, "binary-file")
        self.assertEqual(privacy_scan.binary_finding("x", "docs/screenshot.png", 10_000).rule, "binary-file")
        self.assertIsNone(privacy_scan.binary_finding("x", "assets/icon.png", 10_000))
        self.assertEqual(privacy_scan.binary_finding("x", "assets/icon.png", 3_000_000).rule, "oversized-asset")


class RepositoryTests(unittest.TestCase):
    def setUp(self):
        self._temp = tempfile.TemporaryDirectory()
        self.addCleanup(self._temp.cleanup)
        self.root = Path(self._temp.name)
        self.git("init", "--quiet", "--initial-branch=main")

    def git(self, *args, email="1+dev" + AT + "users.noreply.github.com"):
        env = dict(os.environ, GIT_AUTHOR_NAME="Dev", GIT_COMMITTER_NAME="Dev",
                   GIT_AUTHOR_EMAIL=email, GIT_COMMITTER_EMAIL=email,
                   GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_SYSTEM=os.devnull)
        subprocess.run(["git", *args], cwd=self.root, env=env, check=True, capture_output=True)

    def commit(self, message, **kwargs):
        self.git("add", "-A")
        self.git("commit", "--quiet", "--allow-empty", "-m", message, **kwargs)

    def run_scan(self, *args):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
            status = privacy_scan.main(["--root", str(self.root), *args])
        return status, out.getvalue()

    def test_clean_tree_and_history_pass(self):
        (self.root / "notes.md").write_text("write to alice@example.com\n")
        self.commit("add notes")
        self.assertEqual(self.run_scan("--tree", "--commits", "HEAD")[0], 0)

    def test_tree_scan_reports_path_and_line_but_not_the_value(self):
        (self.root / "notes.md").write_text("first line\nwrite to " + REAL_LOOKING_EMAIL + "\n")
        (self.root / "tool.bin").write_bytes(b"\0\1\2" * 100)
        status, out = self.run_scan("--tree")
        self.assertEqual(status, 1)
        self.assertIn("notes.md: email x1 lines 2", out)
        self.assertIn("tool.bin: binary-file x1", out)
        self.assertNotIn(REAL_LOOKING_EMAIL, out)
        self.assertIn(REAL_LOOKING_EMAIL, self.run_scan("--tree", "--show-values")[1])

    def test_ignored_files_are_not_scanned(self):
        (self.root / ".gitignore").write_text("local.env\n")
        (self.root / "local.env").write_text("OWNER=" + REAL_LOOKING_EMAIL + "\n")
        self.assertEqual(self.run_scan("--tree")[0], 0)

    def test_a_value_removed_later_is_still_found_in_history(self):
        (self.root / "notes.md").write_text("write to " + REAL_LOOKING_EMAIL + "\n")
        self.commit("add notes")
        (self.root / "notes.md").write_text("write to alice@example.com\n")
        self.commit("use a synthetic address")
        self.assertEqual(self.run_scan("--tree")[0], 0)
        status, out = self.run_scan("--commits", "HEAD")
        self.assertEqual(status, 1)
        self.assertIn("notes.md: email x1 lines 1", out)

    def test_commit_identity_and_message_are_checked(self):
        self.commit("thanks " + REAL_LOOKING_EMAIL, email="dev" + AT + "corp-mail" + ".io")
        status, out = self.run_scan("--commits", "HEAD")
        self.assertEqual(status, 1)
        self.assertIn(":author: identity-not-noreply x1", out)
        self.assertIn(":committer: identity-not-noreply x1", out)
        self.assertIn(":message: email x1", out)


if __name__ == "__main__":
    unittest.main()
