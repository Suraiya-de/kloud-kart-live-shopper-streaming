"""Unit tests for jobs/kk_rules.py, the plain-Python parsing rules.

These tests need no Spark and no database. They check that one raw CSV line is
cleaned and judged the way the data rules say (see data_findings.md).

How to run them from the repo root:
    py -3.10 -m unittest discover -s tests -v

How unittest works, for the reader: each method whose name starts with "test"
is one test. It runs the code, then uses assert methods (assertEqual,
assertIn, assertIsNone) to state what must be true. If an assertion is false
the test fails and prints why.
"""
import csv
import datetime as dt
import io
import sys
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

# Put the "jobs" folder on Python's import path so "import kk_rules" works.
# __file__ is this file; parents[1] is the repo root.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))

import kk_rules

UTC = dt.timezone.utc
# Pretend the file landed at 10:00:05 UTC on 17 December 2026.
LANDED = dt.datetime(2026, 12, 17, 10, 0, 5, tzinfo=UTC)
EVENT_ID = "e-0000000000001"


def event_line(**overrides):
    """Builds one valid CSV event line for a test, with optional changes.

    Why it exists: every test needs a realistic line. Starting from one good
    line and changing a single field keeps each test short and clear.
    Goes in: keyword overrides, e.g. event_line(quantity="0") replaces the
    quantity. (**overrides gathers all name=value arguments into a dict.)
    Comes out: the line as text, such as
    'e-0000000000001,2026-12-17 10:00:00,s-1,c-1,9001,Phones and Accessories,...'.
    Side effects: none. (The default line has event_type "checkout", currency
    "GHp" (pesewas) and a city with a comma, so it also triggers repairs.)
    """
    # The default values of a good line, as a dict.
    fields = {
        "event_id": EVENT_ID,
        "event_time": "2026-12-17 10:00:00",
        "session_id": "s-1",
        "customer_id": "c-1",
        "product_id": "9001",
        "category": "Phones and Accessories",
        "event_type": "checkout",
        "quantity": "2",
        "unit_price": "100.00",
        "currency": "GHp",
        "device": "android",
        "city": "Accra, Greater Accra",
    }
    # Replace the defaults with whatever the test asked to change.
    fields.update(overrides)
    # Write the values with the csv module so quotes and commas are handled
    # properly (the city "Accra, Greater Accra" gets quoted). StringIO is an
    # in-memory text file. The generator picks each value in column order.
    output = io.StringIO(newline="")
    csv.writer(output, lineterminator="").writerow(
        fields[name]
        for name in (
            "event_id", "event_time", "session_id", "customer_id", "product_id",
            "category", "event_type", "quantity", "unit_price", "currency",
            "device", "city",
        )
    )
    return output.getvalue()


class ParseLineTests(unittest.TestCase):
    """Tests for kk_rules.parse_line() and kk_rules.read_lines()."""

    def test_normalizes_checkout_and_pesewa_price(self):
        """A "checkout" in pesewas becomes a purchase priced in cedis.

        Checks: the line is accepted, "checkout" becomes "purchase", a price of
        100 pesewas becomes 1.00 cedi, the city loses ", Greater Accra", and
        the repairs are noted in dq_flags.
        """
        parsed = kk_rules.parse_line(event_line(), LANDED)

        self.assertIsNone(parsed["reject_reason"])
        self.assertEqual(parsed["event_type"], "purchase")
        self.assertEqual(parsed["unit_price_ghs"], Decimal("1.00"))
        self.assertEqual(parsed["city"], "Accra")
        self.assertIn("price_in_pesewas", parsed["dq_flags"])
        self.assertIn("city_trimmed", parsed["dq_flags"])

    def test_quarantines_non_positive_quantity(self):
        """A quantity of 0 is rejected with the reason "bad_quantity".

        Why it matters: rejected lines go to quarantine, not the scoreboard.
        """
        parsed = kk_rules.parse_line(event_line(quantity="0"), LANDED)

        self.assertEqual(parsed["reject_reason"], "bad_quantity")

    def test_parses_day_first_time_as_utc_and_marks_lost_seconds(self):
        """A time like "17/12/2026 10:00" is read day-first, as UTC.

        Checks: it becomes 17 December 2026 10:00 UTC, and the flag
        "time_minute_precision" records that the seconds were never supplied.
        """
        parsed = kk_rules.parse_line(
            event_line(event_time="17/12/2026 10:00"), LANDED
        )

        self.assertEqual(
            parsed["event_time"], dt.datetime(2026, 12, 17, 10, 0, tzinfo=UTC)
        )
        self.assertIn("time_minute_precision", parsed["dq_flags"])

    def test_headerless_file_keeps_its_first_event(self):
        """A file with no header row must not lose its first line (F-03).

        Writes a one-line file to a temporary folder, reads it back with
        read_lines(), and checks the event on line one is still there.
        Side effects: creates and then deletes a temporary folder.
        """
        # TemporaryDirectory makes a scratch folder and deletes it at the end
        # of the "with" block.
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "events_000001.csv"
            path.write_text(event_line() + "\n", encoding="utf-8")

            lines = kk_rules.read_lines(str(path))

        self.assertEqual(lines, [event_line()])
        self.assertEqual(kk_rules.parse_line(lines[0], LANDED)["event_id"], EVENT_ID)


# Lets you run this file directly: python tests/test_kk_rules.py
if __name__ == "__main__":
    unittest.main()
