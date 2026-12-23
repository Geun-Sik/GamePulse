import unittest
from gamepulse.events import fixture, validate


class FixtureTest(unittest.TestCase):
    def test_reproducible_for_same_seed(self):
        a = list(fixture())
        self.assertEqual(a, list(fixture()))
        self.assertNotEqual(a, list(fixture(43)))
        self.assertEqual(len({e["event_id"] for e in a}), 3)

    def test_session_and_event_order(self):
        events = list(fixture())
        self.assertEqual(len({e["session_id"] for e in events}), 1)
        self.assertEqual([e["event_type"] for e in events],
                         ["session_start", "tutorial_start", "tutorial_complete"])
        self.assertEqual([e["event_ts"] for e in events], sorted(e["event_ts"] for e in events))

    def test_rejects_bad_fields(self):
        for change in ({"event_id": "invalid"}, {"event_type": "unknown"},
                       {"schema_version": True}, {"event_ts": "2026-12-18T09:00:00"},
                       {"extra_field": "invalid"}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                validate(dict(next(fixture()), **change))
