#!/usr/bin/env python3
"""Refuses outgoing HTTP clients made without a TLS connector (E39-9).

ureq is built with native-tls only and never uses it unless an agent is given a connector, so a
bare `ureq::AgentBuilder::new()`, `ureq::agent()` or `ureq::get/post/put/delete/request(...)`
fails every https:// call. Use `connectors::http::builder()` (or, in vector-writer,
`crate::http_builder()`). Test code (a file's `#[cfg(test)]` module and tests/ folders) may call
plain http on this machine and is not checked.
"""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
# The builders themselves, and the secret store's client, which sets its own connector.
ALLOWED = {
    "crates/connectors/src/http.rs",
    "apps/vector-writer/src/lib.rs:http_builder",
    "crates/connectors/src/secrets.rs",
}
BARE = re.compile(r"ureq::(AgentBuilder::new\(\)|agent\(\)|(get|post|put|patch|delete|head|request)\()")

found = []
for path in sorted(ROOT.glob("*/*/src/**/*.rs")):
    rel = path.relative_to(ROOT).as_posix()
    if rel in ALLOWED:
        continue
    text = path.read_text(encoding="utf-8")
    cut = re.search(r"^#\[cfg\(test\)\]", text, re.M)
    if cut:
        text = text[: cut.start()]
    function = ""
    for number, line in enumerate(text.splitlines(), 1):
        m = re.match(r"\s*(pub(\([^)]*\))? )?fn (\w+)", line)
        if m:
            function = m.group(3)
        if BARE.search(line) and f"{rel}:{function}" not in ALLOWED:
            found.append(f"{rel}:{number}: {line.strip()}")
if found:
    print("outgoing HTTP clients without TLS (use connectors::http::builder()):")
    print("\n".join(found))
    sys.exit(1)
print("ok: every outgoing HTTP client sets TLS")
