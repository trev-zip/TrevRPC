"""Checks that the code the baselines copy from the TrevRPC interop clients, since the baselines do
not depend on TrevRPC, stays the same as the original. Run with
`python3 -I -m unittest discover -s bench`."""

import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# The ticket cache of the first-call scenarios: Go copies the whole file, Rust the part between its
# markers.
GO_TICKETS = ("trevrpc-go/cmd/trevrpc-interop/tickets.go", "bench/baseline/go/tickets.go")
RUST_SESSIONS = (
    "trevrpc-rust/crates/trevrpc-interop/src/sessions.rs",
    "bench/baseline/rust/src/sessions.rs",
)
RUST_START = '// From here to "The copy ends here.",'
RUST_END = "// The copy ends here."


def copied(text: str, start: str, end: str) -> str:
    """The lines of `text` from the one that starts with `start` to the one that is `end`."""
    first = text.index(start)
    last = text.index(end, first) + len(end)
    return text[first:last]


class CopiesTest(unittest.TestCase):
    def read(self, path: str) -> str:
        return (ROOT / path).read_text("utf-8")

    def test_the_go_baseline_ticket_cache_is_the_interop_clients(self) -> None:
        original, copy = (self.read(path) for path in GO_TICKETS)
        self.assertEqual(original, copy)

    def test_the_rust_baseline_session_store_is_the_interop_clients(self) -> None:
        original, copy = (copied(self.read(path), RUST_START, RUST_END) for path in RUST_SESSIONS)
        self.assertIn("impl ClientSessionStore for SignalledTickets", original)
        self.assertEqual(original, copy)


if __name__ == "__main__":
    unittest.main()
