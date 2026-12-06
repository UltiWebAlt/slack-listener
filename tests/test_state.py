import stat
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError, fields
from itertools import count
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier

from bridge.events import Incoming
from bridge.state import Decision, State, StateScopeError


class StateTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "bridge.sqlite3"
        self.keys = count()

    def event(self, root="1.000001", actor="chatgpt", intent="wake", in_thread=True):
        return Incoming(f"event-{next(self.keys)}", root, "message", actor, intent, in_thread)

    def test_cap_two_queues_turn_three_after_reopen(self):
        state = State(self.path, 2)
        self.assertTrue(state.claim(self.event()).allow_chatgpt_mention)
        self.assertFalse(state.claim(self.event()).allow_chatgpt_mention)
        reopened = State(self.path, 2)
        self.assertEqual(reopened.claim(self.event()).kind, "queue")
        self.assertEqual(reopened.claim(self.event()).kind, "queue")

    def test_cap_ten_allows_last_run_without_mention_then_queues(self):
        state = State(self.path, 10)
        for turn in range(1, 10):
            with self.subTest(turn=turn):
                decision = state.claim(self.event())
                self.assertEqual(decision.kind, "run")
                self.assertTrue(decision.allow_chatgpt_mention)
        tenth = state.claim(self.event())
        self.assertEqual(tenth.kind, "run")
        self.assertFalse(tenth.allow_chatgpt_mention)
        eleventh = state.claim(self.event())
        self.assertEqual(eleventh.kind, "queue")
        self.assertFalse(eleventh.allow_chatgpt_mention)
        other = state.claim(self.event("2.000001", in_thread=False))
        self.assertEqual(other.kind, "run")
        self.assertEqual(other.root_ts, "2.000001")
        self.assertTrue(other.allow_chatgpt_mention)

    def test_duplicate_after_reopen_does_not_spend_a_turn(self):
        first_event = self.event()
        State(self.path, 2).claim(first_event)
        reopened = State(self.path, 2)
        self.assertEqual(reopened.claim(first_event).kind, "ignore")
        second = reopened.claim(self.event())
        self.assertEqual(second.kind, "run")
        self.assertFalse(second.allow_chatgpt_mention)
        self.assertEqual(reopened.claim(self.event()).kind, "queue")

    def test_separate_connections_compete_for_the_last_slot(self):
        first, second = State(self.path, 2), State(self.path, 2)
        first.claim(self.event())
        ready = Barrier(2, timeout=5)

        def claim(state, event):
            ready.wait()
            return state.claim(event)

        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = [executor.submit(claim, state, self.event()) for state in (first, second)]
            decisions = [future.result(timeout=10) for future in futures]
        self.assertCountEqual([decision.kind for decision in decisions], ["run", "queue"])
        self.assertTrue(all(not decision.allow_chatgpt_mention for decision in decisions))

    def test_owner_wake_resets_budget_and_duplicate_cannot_reset_it_again(self):
        state = State(self.path, 1)
        state.claim(self.event())
        owner_wake = self.event(actor="owner")
        owner = state.claim(owner_wake)
        self.assertEqual(owner.kind, "run")
        self.assertTrue(owner.allow_chatgpt_mention)
        fresh = state.claim(self.event())
        self.assertEqual(fresh.kind, "run")
        self.assertFalse(fresh.allow_chatgpt_mention)
        self.assertEqual(state.claim(owner_wake).kind, "ignore")
        self.assertEqual(state.claim(self.event()).kind, "queue")

    def test_in_thread_owner_continue_resets_only_that_paused_thread(self):
        first, second = "1.000001", "2.000001"
        state = State(self.path, 1)
        state.claim(self.event(first))
        state.claim(self.event(second))
        command = self.event(first, "owner", "continue")
        resumed = state.claim(command)
        self.assertEqual(resumed.kind, "run")
        self.assertEqual(resumed.root_ts, first)
        self.assertTrue(resumed.allow_chatgpt_mention)
        self.assertIsInstance(resumed.operation_id, str)
        self.assertEqual(state.claim(self.event(second)).kind, "queue")
        self.assertEqual(state.claim(self.event(first)).kind, "run")
        reopened = State(self.path, 1)
        self.assertEqual(reopened.claim(command).kind, "ignore")
        self.assertEqual(reopened.claim(self.event(first)).kind, "queue")

    def test_in_thread_continue_does_not_reset_an_active_thread(self):
        state = State(self.path, 2)
        state.claim(self.event())
        command = self.event(actor="owner", intent="continue")
        none = state.claim(command)
        self.assertEqual(none.kind, "none")
        self.assertIsInstance(none.operation_id, str)
        self.assertFalse(state.claim(self.event()).allow_chatgpt_mention)
        self.assertEqual(State(self.path, 2).claim(command).kind, "ignore")
        self.assertEqual(state.claim(self.event()).kind, "queue")

    def test_unqualified_continue_selects_only_one_paused_thread(self):
        state = State(self.path, 1)
        self.assertEqual(state.continue_thread(None).kind, "none")
        state.claim(self.event())
        resumed = State(self.path, 1).continue_thread(None)
        self.assertEqual(resumed.kind, "run")
        self.assertEqual(resumed.root_ts, "1.000001")
        self.assertTrue(resumed.allow_chatgpt_mention)
        self.assertEqual(state.continue_thread(None).kind, "none")

    def test_choices_follow_pause_order_not_thread_timestamp_or_queue_order(self):
        state = State(self.path, 1)
        older_pause, newer_pause, newest_pause = "10.000001", "2.000001", "1.000001"
        for root in (older_pause, newer_pause, newest_pause, older_pause):
            state.claim(self.event(root))
        reopened = State(self.path, 1)
        choices = reopened.continue_thread(None)
        self.assertEqual(choices.kind, "choose")
        self.assertEqual(choices.choices, (newest_pause, newer_pause, older_pause))
        self.assertEqual(state.continue_thread(newer_pause).kind, "run")
        self.assertEqual(reopened.continue_thread(newer_pause).kind, "none")
        self.assertEqual(reopened.continue_thread(None).choices, (newest_pause, older_pause))

    def test_ambiguous_and_insufficient_top_level_commands_are_deduplicated(self):
        state = State(self.path, 1)
        insufficient = self.event("3.000001", "owner", "continue", False)
        none = state.claim(insufficient)
        self.assertEqual(none.kind, "none")
        self.assertIsInstance(none.operation_id, str)
        state.claim(self.event("1.000001"))
        state.claim(self.event("2.000001"))
        ambiguous = self.event("4.000001", "owner", "continue", False)
        choose = state.claim(ambiguous)
        self.assertEqual(choose.kind, "choose")
        self.assertEqual(choose.choices, ("2.000001", "1.000001"))
        self.assertIsInstance(choose.operation_id, str)
        self.assertNotEqual(choose.operation_id, none.operation_id)
        state.continue_thread("2.000001")
        reopened = State(self.path, 1)
        for command in (insufficient, ambiguous):
            self.assertEqual(reopened.claim(command).kind, "ignore")
        self.assertEqual(reopened.claim(self.event("5.000001", "owner", "continue", False)).root_ts, "1.000001")
        self.assertEqual(reopened.continue_thread(None).kind, "none")

    def test_queue_events_have_stable_distinct_ids_and_leave_budget_unchanged(self):
        state = State(self.path, 1)
        queued = self.event(intent="queue")
        result = state.claim(queued)
        self.assertEqual(result.kind, "queue")
        self.assertFalse(result.allow_chatgpt_mention)
        self.assertIsInstance(result.operation_id, str)
        self.assertEqual(state.claim(queued).kind, "ignore")
        run = state.claim(self.event())
        self.assertEqual(run.kind, "run")
        self.assertNotEqual(result.operation_id, run.operation_id)
        independent = State(self.path.with_name("other.sqlite3"), 1)
        self.assertEqual(independent.claim(queued).operation_id, result.operation_id)

    def test_continuation_ids_change_by_reset_generation_and_target(self):
        first, second = "1.000001", "2.000001"
        state = State(self.path, 1)
        state.claim(self.event(first))
        first_resume = state.continue_thread(first)
        self.assertIsInstance(first_resume.operation_id, str)
        reopened = State(self.path, 1)
        self.assertEqual(reopened.continue_thread(first).kind, "none")
        reopened.claim(self.event(first))
        next_resume = reopened.continue_thread(first)
        self.assertIsInstance(next_resume.operation_id, str)
        self.assertNotEqual(first_resume.operation_id, next_resume.operation_id)
        reopened.claim(self.event(second))
        other_resume = reopened.continue_thread(second)
        self.assertNotIn(other_resume.operation_id, (first_resume.operation_id, next_resume.operation_id))
        independent = State(self.path.with_name("other.sqlite3"), 1)
        independent.claim(self.event(first))
        self.assertEqual(independent.continue_thread(None).operation_id, first_resume.operation_id)

    def test_delegated_agent_top_level_message_does_not_reset_the_budget(self):
        state = State(self.path, 2)
        for _ in range(2):
            state.claim(self.event())
        delegated = state.claim(self.event("3.000001", intent="queue", in_thread=False))
        self.assertEqual(delegated.kind, "queue")
        self.assertEqual(state.claim(self.event()).kind, "queue")

    def test_delegated_agent_continue_does_not_reset_the_budget(self):
        state = State(self.path, 1)
        state.claim(self.event())
        self.assertEqual(state.claim(self.event("2.000001", "chatgpt", "continue")).kind, "queue")

    def test_delegated_agent_continue_queues_without_a_turn(self):
        state = State(self.path, 1)
        state.claim(self.event())
        delegated = state.claim(self.event("2.000001", "chatgpt", "continue"))
        self.assertEqual(delegated.kind, "queue")
        self.assertFalse(delegated.allow_chatgpt_mention)
        self.assertEqual(state.claim(self.event()).kind, "queue")

    def test_unqualified_continue_requires_a_human_owner(self):
        state = State(self.path, 1)
        for root in ("1.000001", "2.000001"):
            for _ in range(2):
                state.claim(self.event(root))
        self.assertEqual(state.claim(self.event("3.000001", "chatgpt", "continue", False)).kind, "queue")
        self.assertEqual(len(state.continue_thread(None).choices), 2)

    def test_unauthorized_control_continue_is_refused(self):
        state = State(self.path, 1)
        state.claim(self.event())
        refused = state.continue_thread("1.000001", authorized=False)
        self.assertEqual(refused.kind, "none")
        self.assertEqual(state.claim(self.event()).kind, "queue")

    def test_exhausted_thread_arms_autoresume_until_it_is_continued(self):
        state = State(self.path, 1)
        root = "9.000001"
        self.assertEqual(state.claim(self.event(root)).kind, "run")
        self.assertEqual(state.claim(self.event(root)).kind, "queue")
        self.assertEqual(state.claim(self.event(root)).kind, "queue")
        self.assertEqual(state.next_due_root(), root)
        self.assertFalse(state.autoresume_due(root, delay=10.0))
        self.assertTrue(state.autoresume_due(root, delay=0.0))
        self.assertEqual(state.continue_thread(root).kind, "run")
        self.assertIsNone(state.next_due_root())

    def test_chatgpt_cannot_reset_a_paused_thread(self):
        state = State(self.path, 1)
        state.claim(self.event())
        self.assertEqual(state.claim(self.event(intent="continue")).kind, "queue")
        self.assertEqual(state.claim(self.event()).kind, "queue")

    def test_scope_binding_persists_and_rejects_each_mismatch(self):
        scope = ("T1", "C1", "session1")
        State(self.path, 10).bind(*scope)
        reopened = State(self.path, 10)
        reopened.bind(*scope)
        for changed in (("T2", "C1", "session1"), ("T1", "C2", "session1"), ("T1", "C1", "session2")):
            with self.subTest(changed=changed), self.assertRaises(StateScopeError):
                reopened.bind(*changed)
        State(self.path, 10).bind(*scope)

    def test_creates_missing_parent_directory_with_owner_only_mode(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        parent = Path(directory.name) / "nested" / "state"
        path = parent / "bridge.sqlite3"
        state = State(path, 2)
        self.assertTrue(parent.is_dir())
        self.assertEqual(stat.S_IMODE(parent.stat().st_mode), 0o700)
        state.bind("T1", "C1", "session1")
        self.assertEqual(state.continue_thread(None).kind, "none")

    def test_database_files_are_owner_only(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "bridge.sqlite3"
            state = State(path, 2)
            state.bind("T1", "C1", "session1")
            self.assertEqual(state.continue_thread(None).kind, "none")
            for suffix in ("", "-wal", "-shm"):
                candidate = path.with_name(path.name + suffix)
                if candidate.exists():
                    self.assertEqual(stat.S_IMODE(candidate.stat().st_mode), 0o600, candidate.name)

    def test_decision_has_only_the_required_fields_and_is_frozen(self):
        decision = State(self.path, 1).claim(self.event())
        self.assertEqual(
            tuple(field.name for field in fields(Decision)),
            ("kind", "root_ts", "allow_chatgpt_mention", "choices", "operation_id"),
        )
        self.assertEqual(decision.choices, ())
        with self.assertRaises(FrozenInstanceError):
            decision.kind = "queue"
