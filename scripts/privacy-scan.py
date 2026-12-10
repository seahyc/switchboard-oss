#!/usr/bin/env python3
"""Scan the tree or a commit range for personal data before it is published.

Switchboard handles private messages, so its fixtures, docs and examples must
only ever contain synthetic values. This scanner looks for the shapes real
values take: e-mail addresses, phone numbers, WhatsApp/Telegram/Lark
identifiers, IP addresses (including 100.64.0.0/10 overlay addresses),
private hostnames, home-directory paths, credentials and committed binaries.

It prints rule names, file paths, line numbers and counts. It never prints the
matched value unless --show-values is given, so its output is safe to paste
into a pull request or an issue.

    scripts/privacy-scan.py --tree                 # files git would publish
    scripts/privacy-scan.py --commits main..HEAD   # every commit in a range
    scripts/privacy-scan.py --tree --deny-file ~/private-values.txt

A deny file holds one literal value per line (blank lines and # comments are
ignored). Keep it outside the repository: it lists the real values you never
want to publish. A line ending a real fixture can be exempted with the comment
`privacy-scan: allow <rule>`; use that only for values that are synthetic by
construction and say why on the same line.

Exit status: 0 when nothing is found, 1 when there are findings, 2 on usage or
git errors.
"""
from __future__ import annotations

import argparse
import ipaddress
import re
import subprocess
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path

# ---------------------------------------------------------------------------
# What counts as synthetic
# ---------------------------------------------------------------------------

SYNTHETIC_EMAIL_DOMAINS = (
    "example.com", "example.org", "example.net", "example.invalid",
    "users.noreply.github.com", "noreply.github.com", "anthropic.com",
    "test", "localhost", "invalid", "example",
)
# Addresses that are part of a protocol or a tool, not a person.
PROTOCOL_EMAILS = {"git@github.com", "noreply@anthropic.com"}
# Server parts of WhatsApp JIDs and Matrix ids look like e-mail domains.
NOT_EMAIL_DOMAINS = (
    "s.whatsapp.net", "g.us", "c.us", "lid", "newsletter", "broadcast",
    "meta.local", "hosted", "hosted.lid", "bot", "msgr",
)
DOCUMENTATION_NETS = [ipaddress.ip_network(n) for n in (
    "192.0.2.0/24", "198.51.100.0/24", "203.0.113.0/24",
)]
OVERLAY_NET = ipaddress.ip_network("100.64.0.0/10")
WELL_KNOWN_IPS = {"0.0.0.0", "255.255.255.255", "1.1.1.1", "8.8.8.8", "8.8.4.4"}
PLACEHOLDER_USERS = {
    "user", "you", "me", "username", "example", "runner", "alice", "bob",
    "name", "shared", "yourname", "your-user", "your_user", "someone",
}


def digits_look_synthetic(digits: str) -> bool:
    """True for numbers nobody was assigned: 555 ranges, runs and sequences."""
    if "555" in digits:
        return True
    if re.search(r"(\d)\1{3,}", digits):
        return True
    for seq in ("0123456789", "9876543210"):
        for i in range(len(seq) - 5):
            if seq[i:i + 6] in digits:
                return True
    if digits.startswith("447700900"):  # Ofcom drama range
        return True
    return False


def hex_looks_synthetic(hexpart: str) -> bool:
    """True for ids such as 000…001 or aaaa…: at most three distinct symbols,
    or a long run of one symbol."""
    return len(set(hexpart)) <= 3 or re.search(r"(.)\1{11,}", hexpart) is not None


# ---------------------------------------------------------------------------
# Rules
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Rule:
    name: str
    pattern: re.Pattern
    # is_real(match, line) -> bool; False drops a synthetic or irrelevant match.
    is_real: object


def _email_is_real(m: re.Match, line: str) -> bool:
    addr = m.group(0).lower()
    if addr in PROTOCOL_EMAILS:
        return False
    domain = addr.rsplit("@", 1)[1]
    if domain in NOT_EMAIL_DOMAINS or domain.endswith(".local"):
        return False
    for ok in SYNTHETIC_EMAIL_DOMAINS:
        if domain == ok or domain.endswith("." + ok):
            return False
    # A scoped package or an import path, not an address.
    if m.start() > 0 and line[m.start() - 1] in "/@":
        return False
    return True


def _digits_are_real(group: int | str = 0):
    def check(m: re.Match, line: str) -> bool:
        digits = re.sub(r"\D", "", m.group(group))
        return not digits_look_synthetic(digits)
    return check


def _hex_is_real(group: int | str = 1):
    def check(m: re.Match, line: str) -> bool:
        return not hex_looks_synthetic(m.group(group).lower())
    return check


def _ip_is_real(m: re.Match, line: str) -> bool:
    text = m.group(0)
    try:
        ip = ipaddress.ip_address(text)
    except ValueError:
        return False
    if text in WELL_KNOWN_IPS or ip.is_loopback or ip.is_unspecified:
        return False
    if any(ip in net for net in DOCUMENTATION_NETS):
        return False
    # A dotted version next to a version marker, or a product token such as a
    # browser's "Name/<version>", is not an address. "//" (a URL host) still is.
    before = line[max(0, m.start() - 12):m.start()].lower()
    if re.search(r"(version|ver|v|release|go)\s*[:=]?\s*$", before) or re.search(r"[a-z]/$", before):
        return False
    # A network in CIDR notation (host bits zero) names a range, not a machine.
    cidr = re.match(r"/(\d{1,2})(?!\d)", line[m.end():])
    if cidr and int(cidr.group(1)) < 32:
        try:
            ipaddress.ip_network(f"{text}/{cidr.group(1)}", strict=True)
            return False
        except ValueError:
            pass
    return True


def _home_is_real(m: re.Match, line: str) -> bool:
    return m.group(1).lower() not in PLACEHOLDER_USERS


def _always(m: re.Match, line: str) -> bool:
    return True


def _telegram_id_is_real(m: re.Match, line: str) -> bool:
    return not digits_look_synthetic(m.group(1))


RULES = [
    Rule("email", re.compile(r"[A-Za-z0-9][A-Za-z0-9._%+-]*@(?:[A-Za-z0-9-]+\.)+[A-Za-z]{2,}"), _email_is_real),
    Rule("phone-e164", re.compile(r"(?<![\w.+])\+[1-9]\d{7,14}(?!\d)"), _digits_are_real()),
    Rule("phone-in-context", re.compile(
        r"(?i)\b(?:phone|mobile|msisdn|tel|whatsapp|wa)\b[^\n]{0,24}?(?<![\w.])(\d{9,15})(?![\w.])"), _digits_are_real(1)),
    Rule("whatsapp-jid", re.compile(
        r"(?<![\w.])(\d{6,20}(?:[:.]\d+)?(?:-\d{6,20})?)@(?:s\.whatsapp\.net|c\.us|g\.us|lid|newsletter|broadcast)\b"),
        _digits_are_real(1)),
    Rule("telegram-id", re.compile(r"(?i)\btelegram:(?:user|chat|channel|group)?:?(-?\d{6,})\b"), _telegram_id_is_real),
    Rule("telegram-channel-id", re.compile(r"(?<![\w.])-100(\d{9,11})(?!\d)"), _telegram_id_is_real),
    Rule("telegram-bot-token", re.compile(r"(?<![\w])\d{8,10}:[A-Za-z0-9_-]{35}(?![\w-])"), _always),
    Rule("lark-id", re.compile(r"\b(?:o[ucn]|om|omt|cli)_x?([0-9a-fA-F]{16,40})\b"), _hex_is_real(1)),
    Rule("ipv4", re.compile(r"(?<![\w.])(?:25[0-5]|2[0-4]\d|1?\d?\d)(?:\.(?:25[0-5]|2[0-4]\d|1?\d?\d)){3}(?![\w]|\.\d)"), _ip_is_real),
    Rule("overlay-ipv6", re.compile(r"(?i)\bfd7a:115c:a1e0:[0-9a-f:]+"), _always),
    Rule("private-hostname", re.compile(
        r"(?i)\b[a-z0-9][a-z0-9-]*(?:\.[a-z0-9-]+)*\.(?:ts\.net|tailscale\.net|oraclecloud\.com|oraclevcn\.com|"
        r"duckdns\.org|ngrok\.io|ngrok-free\.app|nip\.io|sslip\.io|home\.arpa|lan|internal|corp)\b"), _always),
    Rule("home-path", re.compile(r"(?:/home|/Users)/([A-Za-z0-9._-]+)(?=/|\b)"), _home_is_real),
    Rule("windows-home-path", re.compile(r"(?i)\b[a-z]:\\Users\\([A-Za-z0-9._-]+)"), _home_is_real),
    Rule("credential", re.compile(
        r"(?:xox[abpors]-\d{6,}-[A-Za-z0-9-]{10,}|gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{30,}|"
        r"AKIA[0-9A-Z]{16}|sk-[A-Za-z0-9_-]{24,}|AIza[0-9A-Za-z_-]{30,}|"
        r"-----BEGIN (?:[A-Z ]+ )?PRIVATE KEY-----|eyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,})"), _always),
]

ALLOW_MARKER = re.compile(r"privacy-scan:\s*allow\s+([a-z0-9-]+(?:\s*,\s*[a-z0-9-]+)*)")
BINARY_OK_SUFFIXES = (".png", ".jpg", ".jpeg", ".gif", ".ico", ".svg", ".webp")
BINARY_OK_DIRS = ("assets/",)
MAX_ASSET_BYTES = 2 * 1024 * 1024


@dataclass
class Finding:
    where: str   # path, or "<sha>:<path>", or "<sha>:message"
    line: int
    rule: str
    value: str


def scan_line(text: str, deny: list[str]):
    allowed: set[str] = set()
    marker = ALLOW_MARKER.search(text)
    if marker:
        allowed = {name.strip() for name in marker.group(1).split(",")}
    for rule in RULES:
        if rule.name in allowed:
            continue
        for m in rule.pattern.finditer(text):
            if rule.is_real(m, text):
                yield rule.name, m.group(0)
    if deny:
        lowered = text.lower()
        for value in deny:
            if value in lowered:
                yield "deny-list", value


def scan_text(where: str, text: str, deny: list[str], first_line: int = 1):
    for offset, line in enumerate(text.splitlines()):
        for rule, value in scan_line(line, deny):
            yield Finding(where, first_line + offset, rule, value)


def is_binary(data: bytes) -> bool:
    return b"\0" in data[:8192]


def binary_finding(where: str, path: str, size: int):
    ok_type = path.lower().endswith(BINARY_OK_SUFFIXES) and path.startswith(BINARY_OK_DIRS)
    if not ok_type:
        return Finding(where, 0, "binary-file", f"{size} bytes")
    if size > MAX_ASSET_BYTES:
        return Finding(where, 0, "oversized-asset", f"{size} bytes")
    return None


def git(*args: str, cwd: Path) -> bytes:
    result = subprocess.run(["git", *args], cwd=cwd, capture_output=True)
    if result.returncode != 0:
        sys.stderr.write(result.stderr.decode("utf-8", "replace"))
        raise SystemExit(2)
    return result.stdout


# ---------------------------------------------------------------------------
# Tree mode
# ---------------------------------------------------------------------------

def scan_tree(root: Path, deny: list[str]):
    listing = git("ls-files", "-z", "--cached", "--others", "--exclude-standard", cwd=root)
    paths = sorted({p for p in listing.decode("utf-8", "replace").split("\0") if p})
    scanned = 0
    for rel in paths:
        path = root / rel
        if not path.is_file() or path.is_symlink():
            continue
        data = path.read_bytes()
        scanned += 1
        if is_binary(data):
            finding = binary_finding(rel, rel, len(data))
            if finding:
                yield finding
            continue
        yield from scan_text(rel, data.decode("utf-8", "replace"), deny)
        for rule, value in scan_line(rel, deny):  # the path itself
            yield Finding(rel, 0, rule + "-in-path", value)
    print(f"scanned {scanned} files in the tree", file=sys.stderr)


# ---------------------------------------------------------------------------
# Commit mode
# ---------------------------------------------------------------------------

NOREPLY = re.compile(r"@users\.noreply\.github\.com$|^noreply@github\.com$")
HUNK = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@")


def scan_commits(root: Path, rev_range: str, deny: list[str]):
    shas = git("rev-list", "--reverse", rev_range, cwd=root).decode().split()
    for sha in shas:
        short = sha[:9]
        meta = git("show", "-s", "--format=%an%x00%ae%x00%cn%x00%ce%x00%B", sha, cwd=root).decode("utf-8", "replace")
        author_name, author_email, committer_name, committer_email, message = meta.split("\0", 4)
        for role, email in (("author", author_email), ("committer", committer_email)):
            if not NOREPLY.search(email.strip().lower()):
                yield Finding(f"{short}:{role}", 0, "identity-not-noreply", email)
        yield from scan_text(f"{short}:message", message, deny)

        numstat = git("show", "--format=", "--numstat", "-z", "--no-renames", sha, cwd=root).decode("utf-8", "replace")
        for entry in filter(None, numstat.split("\0")):
            parts = entry.split("\t", 2)
            if len(parts) == 3 and parts[0] == "-" and parts[1] == "-":
                path = parts[2]
                size_out = subprocess.run(["git", "cat-file", "-s", f"{sha}:{path}"], cwd=root, capture_output=True)
                if size_out.returncode != 0:
                    continue  # the commit deleted the binary
                finding = binary_finding(f"{short}:{path}", path, int(size_out.stdout.strip() or 0))
                if finding:
                    yield finding

        patch = git("show", "--format=", "--unified=0", "--no-renames", "--no-color", sha, cwd=root).decode("utf-8", "replace")
        path, new_line = "", 0
        for raw in patch.splitlines():
            if raw.startswith("+++ "):
                path = raw[6:] if raw.startswith("+++ b/") else ""
                if path:
                    for rule, value in scan_line(path, deny):
                        yield Finding(f"{short}:{path}", 0, rule + "-in-path", value)
                continue
            hunk = HUNK.match(raw)
            if hunk:
                new_line = int(hunk.group(1))
                continue
            if raw.startswith("+") and not raw.startswith("+++") and path:
                for rule, value in scan_line(raw[1:], deny):
                    yield Finding(f"{short}:{path}", new_line, rule, value)
                new_line += 1
    print(f"scanned {len(shas)} commits in {rev_range}", file=sys.stderr)


# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------

def load_deny(path: str | None) -> list[str]:
    if not path:
        return []
    values = []
    for line in Path(path).expanduser().read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            values.append(line.lower())
    return sorted(set(values))


def report(findings: list[Finding], show_values: bool) -> None:
    if not findings:
        print("privacy scan: no findings")
        return
    by_rule = Counter(f.rule for f in findings)
    print(f"privacy scan: {len(findings)} finding(s)")
    for rule, count in sorted(by_rule.items()):
        print(f"  {rule}: {count}")
    grouped: dict[tuple[str, str], list[Finding]] = defaultdict(list)
    for f in findings:
        grouped[(f.where, f.rule)].append(f)
    print()
    for (where, rule), items in sorted(grouped.items()):
        lines = sorted({i.line for i in items if i.line})
        shown = ",".join(map(str, lines[:12])) + ("…" if len(lines) > 12 else "")
        location = f" lines {shown}" if lines else ""
        print(f"{where}: {rule} x{len(items)}{location}")
        if show_values:
            for item in items:
                print(f"    {item.line}: {item.value}")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--tree", action="store_true", help="scan the files git would publish from the working tree")
    parser.add_argument("--commits", metavar="RANGE", help="scan every commit in a range, e.g. origin/main..HEAD")
    parser.add_argument("--deny-file", metavar="PATH", help="literal values that must never appear (kept outside the repo)")
    parser.add_argument("--show-values", action="store_true", help="print matched values (local use only)")
    parser.add_argument("--root", default=".", help="repository root (default: current directory)")
    args = parser.parse_args(argv)
    if not args.tree and not args.commits:
        parser.error("choose --tree, --commits RANGE, or both")

    root = Path(git("rev-parse", "--show-toplevel", cwd=Path(args.root)).decode().strip())
    deny = load_deny(args.deny_file)
    findings: list[Finding] = []
    if args.tree:
        findings.extend(scan_tree(root, deny))
    if args.commits:
        findings.extend(scan_commits(root, args.commits, deny))
    report(findings, args.show_values)
    return 1 if findings else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
