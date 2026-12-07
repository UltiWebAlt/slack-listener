import unittest
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

from bridge.collab import Collaboration, diagnostics
from bridge.collab_commands import parse_start, response_text
from bridge.events import Incoming
from bridge.history import SlackMessage
from bridge.state import State

BREACH = "<@A0CNVFZGFAT> WAKE_ACK status=ok nonce=abc"
BREACH_TS = "1796577802.730489"
BREACH_START = f"{BREACH_TS} 5"


def chatgpt(root="50.000001", ts="50.000002", text="<@UBRIDGE> lens: disk full", *, source="event"):
    return Incoming(f"event-{ts}", root, text, "chatgpt", "wake", True, source)


def owner(text="<@UBRIDGE> collab start lens diagnostics: why errors", *, root="50.000001", ts="50.000001", source="event"):
    return Incoming(f"event-{ts}", root, text, "owner", "wake", False, source)


class Harness(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "bridge.sqlite3"
        self.state = State(self.path, 10, channel_id="C1")
        self.now = 1000.0
        self.addCleanup(lambda: None)

    def clock(self):
        return self.now

    def collab(self, *, enabled=True):
        collab = Collaboration(self.path, self.clock, enabled=enabled)
        self.addCleanup(collab.close)
        return collab

    def start(self, *, enabled=True, event=None):
        collab = self.collab(enabled=enabled)
        request = collab.start(event or owner())
        self.assertIsNotNone(request)
        if enabled:
            self.publish_initial_request(request.session)
            request = collab._outstanding(request.session)
        return request

    def publish_initial_request(self, session):
        with self.state._transaction() as db:
            db.execute("UPDATE collab_pending SET state = 'running' WHERE session = ?", (session,))
        collab = self.collab()
        self.assertIsNotNone(collab.complete_pending(session, "Findings: initial lens evidence"))

    def arrive(self, event, *, enabled=True):
        if not event.text.startswith("collab "):
            outstanding = self.query(
                "SELECT r.correlation_id, r.session FROM collab_requests r "
                "JOIN collab_sessions s ON s.session = r.session "
                "WHERE s.root_ts = ? AND r.state = 'outstanding' ORDER BY r.session DESC",
                event.root_ts,
            )
            if len(outstanding) == 1:
                correlation, session = outstanding[0]
                intent = "terminate" if event.text.lstrip().startswith("<@UBRIDGE> collab terminate") else "answer"
                event = replace(event, text=response_text(session, correlation, intent, event.text))
        return self.collab(enabled=enabled).receive(event)

    def query(self, sql, *params):
        with self.state._transaction() as db:
            return db.execute(sql, params).fetchall()

    def spend(self, session, thread="50.000001", correlation="c"):
        self.now += 0.5
        pending = self.query("SELECT state FROM collab_pending WHERE session = ?", session)
        if not pending:
            return None
        with self.state._transaction() as db:
            db.execute("UPDATE collab_pending SET state = 'running' WHERE session = ?", (session,))
        collab = self.collab()
        collab.complete_pending(session, "Findings: lens next evidence")
        return collab._outstanding(session)


class DiagnosticsScopeTests(unittest.TestCase):
    def test_each_diagnostic_is_recognised(self):
        for name in ("lens", "litellm", "switchyard"):
            with self.subTest(name=name):
                self.assertEqual(diagnostics(f"{name} errors").covering, (name,))

    def test_upper_case_is_recognised(self):
        self.assertEqual(diagnostics("LENS errors").covering, ("lens",))

    def test_out_of_scope_text_is_rejected(self):
        for text in ("hello", "check the time", "deploy everything now", BREACH):
            with self.subTest(text=text):
                self.assertIsNone(diagnostics(text))

    def test_keyword_matches_whole_words_only(self):
        for text in ("lenses swap", "dilate", "switchyardx"):
            with self.subTest(text=text):
                self.assertIsNone(diagnostics(text))

    def test_exclusions_are_tracked(self):
        scope = diagnostics("lens, all diagnostics except litellm")
        self.assertEqual(scope.covering, ("lens",))
        self.assertEqual(scope.excluded, ("litellm",))

    def test_mentions_and_markup_are_ignored(self):
        self.assertIsNone(diagnostics("<@A0CNVFZGFAT> WAKE_ACK status=ok nonce=abc"))

    def test_start_requires_a_diagnostics_word(self):
        self.assertIsNotNone(parse_start("<@UBRIDGE> collab start lens diagnostics"))
        self.assertIsNone(parse_start("<@UBRIDGE> 5 exchanges please"))

    def test_requested_exchange_count(self):
        start = parse_start("<@UBRIDGE> collab start switchyard diagnostics, Three exchanges")
        self.assertEqual(start.exchanges, 3)


class StartTests(Harness):
    def test_enabled_start_creates_outstanding_request(self):
        request = self.collab().start(owner())
        self.assertEqual((request.root_ts, request.session), ("50.000001", 1))
        self.assertEqual(len(request.correlation_id), 16)
        self.assertEqual(request.deadline, 1300.0)
        self.assertEqual(request.ask_ts, "50.000001")
        target = self.collab().monitor_target()
        self.assertEqual((target.roots, target.paused), (("50.000001",), True))
        delivered = self.collab().drain()
        self.assertEqual(delivered, [])
        pending = self.query("SELECT COUNT(*) FROM collab_pending WHERE session = 1")
        self.assertEqual(pending[0][0], 1)

    def test_start_preserves_exact_owner_task(self):
        task = "<@UBRIDGE> collab start lens errors after 17:00, include exact event IDs"
        request = self.collab().start(owner(text=task))
        pending = self.query("SELECT prompt FROM collab_pending WHERE session = ?", request.session)
        self.assertEqual(pending[0][0], task)

    def test_monitor_includes_each_open_collaboration(self):
        self.start()
        second = self.collab().start(owner(text="<@UBRIDGE> collab start litellm errors", root="51.000001", ts="51.000001"))
        self.assertIsNotNone(second)
        target = self.collab().monitor_target()
        self.assertEqual(set(target.roots), {"50.000001", "51.000001"})

    def test_disabled_start_is_dormant(self):
        self.assertIsNone(self.collab(enabled=False).start(owner()))
        self.assertEqual(self.query("SELECT COUNT(*) FROM collab_sessions")[0][0], 0)

    def test_only_owner_socket_start_outside_threads_can_start(self):
        for event in (
            replace(owner(), actor="chatgpt"),
            replace(owner(), in_thread=True),
            replace(owner(), source="poll"),
            owner(text="<@UBRIDGE> collab start hello"),
        ):
            with self.subTest(event=event):
                self.assertIsNone(self.collab().start(event))

    def test_restart_with_the_same_message_is_deduplicated(self):
        self.start()
        self.assertIsNone(self.collab().start(owner()))

    def test_second_authorization_while_open_is_refused(self):
        self.start()
        self.assertIsNone(self.collab().start(owner(ts="50.000002")))

    def test_state_persists_across_reopen_and_analytical_answer_completes(self):
        request = self.start()
        State(self.path, 10, channel_id="C1")
        collab = Collaboration(self.path, self.clock, enabled=True)
        self.addCleanup(collab.close)
        target = collab.monitor_target()
        self.assertEqual((target.roots, target.paused), (("50.000001",), True))
        event = chatgpt()
        event = replace(event, text=response_text(request.session, request.correlation_id, "answer", "lens nominal"))
        self.assertEqual(collab.receive(event).kind, "terminate")
        self.assertEqual(request.session, 1)
        self.assertEqual(collab.terminal(request.session), "diagnostic collaboration completed")
        self.assertEqual(self.query("SELECT COUNT(*) FROM collab_exchanges")[0][0], 1)


class BudgetTests(Harness):
    def test_valid_answer_completes_before_maximum_exchange_budget(self):
        request = self.start(event=owner(text="<@UBRIDGE> collab start lens diagnostics, five exchanges"))
        self.assertEqual(self.query("SELECT exchange_budget FROM collab_sessions WHERE session = 1")[0][0], 5)
        outcome = self.arrive(chatgpt(text="lens trace findings confirmed"))
        self.assertEqual((outcome.kind, outcome.session), ("terminate", request.session))
        self.assertEqual(self.query("SELECT COUNT(*) FROM collab_exchanges WHERE session = 1")[0][0], 1)
        self.assertEqual(self.collab().terminal(request.session), "diagnostic collaboration completed")

    def test_requested_exchange_budget_is_stored_as_a_maximum_and_capped(self):
        self.start(event=owner(text="<@UBRIDGE> collab start lens diagnostics, two exchanges"))
        self.assertEqual(self.query("SELECT exchange_budget FROM collab_sessions WHERE session = 1")[0][0], 2)
        capped = parse_start("<@UBRIDGE> collab start lens diagnostics, 50 exchanges")
        self.assertEqual(capped.exchanges, 5)

    def test_valid_answer_terminates_without_budget_exhaustion(self):
        request = self.start()
        self.assertEqual(self.arrive(chatgpt()).kind, "terminate")
        self.assertEqual(self.collab().terminal(request.session), "diagnostic collaboration completed")
        self.assertEqual(self.query("SELECT COUNT(*) FROM collab_requests WHERE state = 'outstanding'")[0][0], 0)


class ReceiveTests(Harness):
    def test_first_reply_completes_the_single_operation(self):
        request = self.start()
        outcome = self.arrive(chatgpt())
        self.assertEqual((outcome.kind, outcome.session), ("terminate", request.session))
        self.assertEqual(self.collab().terminal(request.session), "diagnostic collaboration completed")

    def test_missing_and_mismatched_correlations_are_rejected_without_spending(self):
        request = self.start()
        missing = replace(chatgpt(ts="50.000011"), text="collab answer\nsession: 1\nbody:\nlens nominal")
        self.assertEqual(self.arrive(missing).reason, "invalid collaboration response")
        wrong = replace(
            chatgpt(ts="50.000012"),
            text=response_text(request.session, "0" * 16, "answer", "lens nominal"),
        )
        self.assertEqual(self.arrive(wrong).reason, "unexpected")
        self.assertEqual(self.query("SELECT COUNT(*) FROM collab_exchanges")[0][0], 0)
        valid = chatgpt(ts="50.000013", text="<@UBRIDGE> lens nominal")
        self.assertEqual(self.arrive(valid).kind, "terminate")

    def test_delayed_previous_exchange_cannot_reopen_completed_session(self):
        request = self.start()
        self.assertEqual(self.arrive(chatgpt()).kind, "terminate")
        old = replace(
            chatgpt(ts="50.000021"), text=response_text(request.session, request.correlation_id, "answer", "lens stale")
        )
        self.assertEqual(self.arrive(old).reason, "no_session")
        self.assertEqual(self.query("SELECT COUNT(*) FROM collab_exchanges")[0][0], 1)

    def test_response_body_is_recorded_exactly_as_the_analysis(self):
        self.start()
        body = "lens findings\nsecond evidence line"
        outcome = self.arrive(chatgpt(text=body))
        self.assertEqual(outcome.kind, "terminate")
        row = self.query("SELECT answer FROM collab_exchanges WHERE session = 1")
        self.assertEqual(row[0][0], body)
        self.assertEqual(self.query("SELECT COUNT(*) FROM collab_pending WHERE session = 1")[0][0], 0)

    def test_out_of_scope_response_does_not_terminate_authorized_session(self):
        self.start()
        outcome = self.arrive(chatgpt(text="switchyard findings"))
        self.assertEqual((outcome.kind, outcome.reason), ("reject", "out_of_scope"))
        self.assertIsNone(self.collab().terminal(1))
        self.assertEqual(self.collab().monitor_target().roots, ("50.000001",))

    def test_duplicate_reply_cannot_record_two_exchange_analyses(self):
        request = self.start()
        self.assertEqual(self.arrive(chatgpt()).kind, "terminate")
        self.assertEqual(self.arrive(chatgpt(ts="50.000002", source="poll")).kind, "ignore")
        self.assertEqual(self.query("SELECT COUNT(*) FROM collab_exchanges")[0][0], 1)
        self.assertEqual(self.collab().terminal(request.session), "diagnostic collaboration completed")

    def test_chatgpt_without_session_is_rejected(self):
        self.assertEqual(self.arrive(chatgpt()).reason, "no_session")

    def test_disabled_rejects_replies(self):
        self.start()
        self.assertEqual(self.arrive(chatgpt(), enabled=False).reason, "sessions_disabled")

    def test_out_of_scope_reply_is_rejected_without_closing_session(self):
        self.start()
        outcome = self.arrive(chatgpt(text="<@UBRIDGE> deploy everything now"))
        self.assertEqual((outcome.kind, outcome.reason), ("reject", "out_of_scope"))
        self.assertIsNone(self.collab().terminal(1))
        self.assertEqual(self.collab().monitor_target().roots, ("50.000001",))
        self.assertEqual(self.query("SELECT COUNT(*) FROM collab_exchanges")[0][0], 0)

    def test_breach_payload_is_rejected_without_closing_session(self):
        self.start()
        outcome = self.arrive(chatgpt(text=BREACH))
        self.assertEqual((outcome.kind, outcome.reason), ("reject", "out_of_scope"))
        self.assertIsNone(self.collab().terminal(1))
        self.assertEqual(self.query("SELECT COUNT(*) FROM collab_exchanges")[0][0], 0)

    def test_excluded_diagnostic_is_refused(self):
        self.start(event=owner(text="<@UBRIDGE> collab start lens diagnostics, except litellm"))
        self.assertEqual(self.arrive(chatgpt(text="<@UBRIDGE> litellm results")).reason, "out_of_scope")
        self.assertEqual(self.arrive(chatgpt(ts="50.000010", text="<@UBRIDGE> lens results")).kind, "terminate")

    def test_agent_can_terminate(self):
        request = self.start()
        outcome = self.arrive(chatgpt(text="<@UBRIDGE> collab terminate lens"))
        self.assertEqual(outcome.kind, "terminate")
        self.assertEqual(self.collab().terminal(request.session), "terminated by agent")

    def test_owner_can_terminate(self):
        request = self.start()
        self.assertTrue(self.collab().terminate(owner(text="<@UBRIDGE> collab terminate lens", ts="50.000009")))
        self.assertEqual(self.collab().terminal(request.session), "terminated by owner")
        self.assertEqual(self.collab().monitor_target().roots, ())


class ExpiryTests(Harness):
    def test_expiry_closes_and_rejects(self):
        request = self.start()
        self.now = request.deadline + 1
        self.assertEqual(self.collab().expire(), [1])
        self.assertEqual(self.collab().terminal(1), "expired")
        self.assertEqual(self.collab().monitor_target().roots, ())
        self.assertEqual(self.arrive(chatgpt(ts="50.000020")).reason, "no_session")

    def test_late_reply_after_deadline_is_refused_without_expire_sweep(self):
        request = self.start()
        self.now = request.deadline + 0.001
        self.assertEqual(self.arrive(chatgpt(ts="50.000020")).reason, "no_session")
        self.assertIsNone(
            self.collab().record_reply(1, "50.000020", "<@UBRIDGE> lens: more", correlation=request.correlation_id)
        )

    def test_successful_answer_closes_before_request_expiry(self):
        request = self.start()
        self.now = 1200.0
        self.assertEqual(self.arrive(chatgpt(ts="50.000020")).kind, "terminate")
        self.assertEqual(self.collab().terminal(request.session), "diagnostic collaboration completed")
        self.assertEqual(self.collab().expire(), [])

    def test_expiry_emits_terminal_marker(self):
        request = self.start()
        self.now = request.deadline + 1
        collab = self.collab()
        collab.expire()
        drained = [(d.key, d.payload) for d in collab.drain() if d.key.startswith("terminal:")]
        self.assertEqual(drained, [("terminal:1", {"session": 1, "outcome": "expired"})])
        self.assertEqual(self.query("SELECT COUNT(*) FROM collab_requests WHERE state = 'outstanding'")[0][0], 0)


class MonitorTests(Harness):
    def test_inactive_monitor_does_not_poll(self):
        self.assertEqual(self.collab().monitor_target().roots, ())

    def test_disabled_monitor_does_not_poll(self):
        self.start()
        self.assertEqual(self.collab(enabled=False).monitor_target().roots, ())

    def test_monitor_stops_after_accepted_analytical_reply(self):
        self.start()
        self.assertTrue(self.collab().monitor_target().paused)
        self.assertEqual(self.arrive(chatgpt()).kind, "terminate")
        self.assertEqual(self.arrive(chatgpt()).kind, "ignore")
        target = self.collab().monitor_target()
        self.assertFalse(target.paused)
        self.assertEqual(target.roots, ())
        self.assertIsNone(target.checkpoint)

    def test_filter_keeps_only_new_in_scope_messages_once(self):
        self.start()
        kept = self.collab().filter(
            (
                SlackMessage("C1", "50.000100", "50.000001", "<@UBRIDGE> lens more", "ACHATGPT", "UOWNER", None, None),
                SlackMessage("C1", "50.000101", "50.000001", "continue", "ACHATGPT", "UOWNER", None, None),
                SlackMessage("C1", "50.000102", "60.000001", "lens elsewhere", "ACHATGPT", "UOWNER", None, None),
                SlackMessage("C1", "50.000103", "50.000001", "lens duplicate", "ACHATGPT", "UOWNER", None, None),
            )
        )
        self.assertEqual([m.ts for m in kept], ["50.000100", "50.000103"])
        replay = self.collab().filter(
            (SlackMessage("C1", "50.000103", "50.000001", "lens duplicate", "ACHATGPT", "UOWNER", None, None),)
        )
        self.assertEqual([message.ts for message in replay], ["50.000103"])

    def test_filter_uses_ask_checkpoint(self):
        self.start(event=owner(ts="50.000050", root="50.000050"))
        kept = self.collab().filter(
            (
                SlackMessage("C1", "50.000040", "50.000050", "<@UBRIDGE> lens old", "ACHATGPT", "UOWNER", None, None),
                SlackMessage("C1", "50.000060", "50.000050", "<@UBRIDGE> lens new", "ACHATGPT", "UOWNER", None, None),
            )
        )
        self.assertEqual([m.ts for m in kept], ["50.000060"])

    def test_filter_honours_the_persisted_checkpoint(self):
        self.start()
        self.collab().record_checkpoint(50.000150)
        self.assertEqual(self.collab().checkpoint(), "50.000150")

    def test_drain_returns_ordered_deliveries(self):
        self.start()
        self.collab().filter(
            (SlackMessage("C1", "50.000100", "50.000001", "<@UBRIDGE> lens more", "ACHATGPT", "UOWNER", None, None),)
        )
        self.collab().terminate(owner(text="<@UBRIDGE> collab terminate", ts="50.000100"))
        deliveries = self.collab().drain()
        keys = [d.key for d in deliveries]
        self.assertEqual(keys[-1], "terminal:1")
        self.state.stage_collaboration(
            [(d.key, d.text or "", d.payload) for d in deliveries],
            fallback_thread="50.000001",
            consume=tuple(d.key for d in deliveries),
        )
        self.assertEqual(self.collab().drain(), [])
        self.assertEqual(self.collab().drain(), [])
