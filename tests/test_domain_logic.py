import json
import unittest
from dataclasses import dataclass
from datetime import date, timedelta

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

import main


@dataclass
class CareerRow:
    person_id: int
    start_date: date
    end_date: date | None
    id: int


class DomainLogicTests(unittest.TestCase):
    def test_company_aliases_normalize_predictably(self):
        self.assertEqual(main.company_key("Acme Technologies Pvt Ltd"), "acme technologies")
        self.assertEqual(main.company_key("ACME Technologies Private Limited"), "acme technologies")

    def test_projection_uses_latest_active_career_without_old_job_erasing_it(self):
        today = date.today()
        old_ended = CareerRow(1, today - timedelta(days=900), today - timedelta(days=500), 1)
        current = CareerRow(1, today - timedelta(days=200), None, 2)
        self.assertIs(main.career_projection([current, old_ended])[1], current)

    def test_projection_ignores_future_and_expired_careers(self):
        today = date.today()
        expired = CareerRow(1, today - timedelta(days=200), today - timedelta(days=1), 1)
        future = CareerRow(1, today + timedelta(days=1), None, 2)
        self.assertEqual(main.career_projection([expired, future]), {})

    def test_upload_type_checks_file_signature(self):
        self.assertTrue(main.valid_file_signature("application/pdf", b"%PDF-1.7"))
        self.assertTrue(main.valid_file_signature("image/png", b"\x89PNG\r\n\x1a\nmore"))
        self.assertFalse(main.valid_file_signature("image/png", b"%PDF-1.7"))
        self.assertFalse(main.valid_file_signature("text/plain", b"text"))

    def test_replay_catches_late_lower_id_and_is_idempotent(self):
        engine = create_engine("sqlite://")
        main.Base.metadata.create_all(engine)
        local_session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        original_session = main.Session
        main.Session = local_session
        try:
            db = local_session()
            high = main.Event(id=2, idempotency_key="event-two", kind="application.status_changed", aggregate="application", aggregate_id="2", payload=json.dumps({"email": "demo@example.test", "to": "SELECTED"}))
            db.add(high); db.commit(); db.close()
            self.assertTrue(main.deliver(2))

            db = local_session()
            low = main.Event(id=1, idempotency_key="event-one", kind="application.status_changed", aggregate="application", aggregate_id="1", payload=json.dumps({"email": "demo2@example.test", "to": "REJECTED"}))
            db.add(low); db.commit()
            candidates = main.replay_batch(db, cursor=0, mode="bookmark", bookmark_id=2)
            db.close()
            self.assertEqual(candidates, [1])
            self.assertTrue(main.deliver(1))
            self.assertFalse(main.deliver(2))

            db = local_session()
            self.assertEqual(db.query(main.Receipt).count(), 2)
            self.assertEqual(db.query(main.Outbox).count(), 2)
            self.assertEqual(db.query(main.Bookmark).one().event_id, 2)
            db.close()
        finally:
            main.Session = original_session
            engine.dispose()


if __name__ == "__main__":
    unittest.main()
