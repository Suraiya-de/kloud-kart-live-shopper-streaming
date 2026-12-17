import csv
import datetime as dt
import io
import sys
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))

import kk_rules


UTC = dt.timezone.utc
LANDED = dt.datetime(2026, 12, 17, 10, 0, 5, tzinfo=UTC)
EVENT_ID = "e-0000000000001"


def event_line(**overrides):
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
    fields.update(overrides)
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
    def test_normalizes_checkout_and_pesewa_price(self):
        parsed = kk_rules.parse_line(event_line(), LANDED)

        self.assertIsNone(parsed["reject_reason"])
        self.assertEqual(parsed["event_type"], "purchase")
        self.assertEqual(parsed["unit_price_ghs"], Decimal("1.00"))
        self.assertEqual(parsed["city"], "Accra")
        self.assertIn("price_in_pesewas", parsed["dq_flags"])
        self.assertIn("city_trimmed", parsed["dq_flags"])

    def test_quarantines_non_positive_quantity(self):
        parsed = kk_rules.parse_line(event_line(quantity="0"), LANDED)

        self.assertEqual(parsed["reject_reason"], "bad_quantity")

    def test_parses_day_first_time_as_utc_and_marks_lost_seconds(self):
        parsed = kk_rules.parse_line(
            event_line(event_time="17/12/2026 10:00"), LANDED
        )

        self.assertEqual(
            parsed["event_time"], dt.datetime(2026, 12, 17, 10, 0, tzinfo=UTC)
        )
        self.assertIn("time_minute_precision", parsed["dq_flags"])

    def test_headerless_file_keeps_its_first_event(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "events_000001.csv"
            path.write_text(event_line() + "\n", encoding="utf-8")

            lines = kk_rules.read_lines(str(path))

        self.assertEqual(lines, [event_line()])
        self.assertEqual(kk_rules.parse_line(lines[0], LANDED)["event_id"], EVENT_ID)


if __name__ == "__main__":
    unittest.main()
