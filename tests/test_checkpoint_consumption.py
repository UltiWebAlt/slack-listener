import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from bridge.collab_commands import response_text
from bridge.config import BridgeConfig
from bridge.events import classify_polled
from bridge.history import SlackMessage
from bridge.service import _polled_shape
from bridge.state import State
from tests.test_collab import chatgpt, owner


def agent(ts, *, root="50.000001", text="<@UBRIDGE> lens is healthy"):
    return SlackMessage("C1", ts, root, text, "ACHATGPT", "UCHATGPT", "BCHATGPT", "bot_message")


class PolledReplyTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "bridge.sqlite3"
        self.state = State(self.path, 10, channel_id="C1")
        self.config = BridgeConfig(
            workspace_id="W1",
            channel_id="C1",
            owner_user_id="UOWNER",
            chatgpt_app_id="ACHATGPT",
            chatgpt_user_id="UCHATGPT",
            session_id="S1",
            service_file=Path(directory.name) / "service.json",
            state_path=self.path,
            control_socket=Path(directory.name) / "control.sock",
            max_bot_turns=10,
            collab_enabled=True,
        )

    def collab(self):
        collab = self.state.collaboration(enabled=True)
        self.addCleanup(collab.close)
        return collab

    def start(self):
        request = self.collab().start(owner(ts="50.000001", root="50.000001"))
        self.assertIsNotNone(request)
        return request

    def test_filter_then_receive_accepts_the_same_message(self):
        started = self.start()
        collab = self.collab()
        self.assertIsNotNone(self.state.claim_pending(started.session))
        self.assertIsNotNone(self.state.answer_pending(started.session, "lens: findings"))
        request = collab._outstanding(started.session)
        text = response_text(request.session, request.correlation_id, "answer", "lens: nominal")
        message = agent("50.000010", text=text)
        kept = collab.filter((message,))
        self.assertEqual(len(kept), 1)
        event = classify_polled(_polled_shape(kept[0]), self.config, "UBRIDGE", "BBRIDGE")
        outcome = collab.receive(event)
        self.assertEqual(outcome.kind, "terminate")
        self.assertEqual(collab.terminal(outcome.session), "diagnostic collaboration completed")


class CheckpointConsumptionTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "bridge.sqlite3"
        self.state = State(self.path, 10, channel_id="C1")

    def collab(self):
        collab = self.state.collaboration(enabled=True)
        self.addCleanup(collab.close)
        return collab

    def start(self):
        request = self.collab().start(owner(ts="50.000001", root="50.000001"))
        self.assertIsNotNone(request)
        return request

    def outstanding_ts(self):
        with self.state._transaction() as db:
            row = db.execute("SELECT MIN(ask_ts) FROM collab_requests WHERE state = 'outstanding'").fetchone()
        return row[0]

    def test_checkpoint_never_passes_an_unanswered_request(self):
        self.start()
        collab = self.collab()
        collab.record_checkpoint("50.090000")
        self.assertEqual(collab.acquisition_floor(collab.checkpoint()), "50.000001")

    def test_reply_at_the_checkpoint_is_not_dropped(self):
        self.start()
        collab = self.collab()
        collab.record_checkpoint("50.000001")
        page = (agent("50.000001"),)
        self.assertNotEqual(collab.filter(page), ())

    def test_reply_after_an_clamped_request_is_acquired(self):
        started = self.start()
        collab = self.collab()
        self.assertIsNotNone(self.state.claim_pending(started.session))
        self.assertIsNotNone(self.state.answer_pending(started.session, "lens: findings"))
        request = collab._outstanding(started.session)
        text = response_text(request.session, request.correlation_id, "answer", "lens: nominal")
        outcome = collab.receive(chatgpt(ts="50.000003", text=text))
        self.assertEqual(outcome.kind, "terminate")
        self.assertEqual(collab.terminal(outcome.session), "diagnostic collaboration completed")
        self.assertIsNone(self.outstanding_ts())
        collab.record_checkpoint("50.090000")
        self.assertEqual(collab.acquisition_floor(collab.checkpoint()), "50.090000")

    def test_floor_is_the_checkpoint_when_nothing_is_outstanding(self):
        collab = self.collab()
        self.assertEqual(collab.acquisition_floor("50.090000"), "50.090000")
        self.assertIsNone(collab.acquisition_floor(None))


if __name__ == "__main__":
    unittest.main()
