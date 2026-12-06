import inspect
import unittest

from slack_sdk.web.base_client import BaseClient

from bridge.history import SlackApiError, WebApiHistory


class RecordingSlackResponse(dict):
    def __init__(self, body):
        super().__init__(body)
        self.status_code = 200
        self.headers = {}


class SignatureStrictClient:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def api_call(
        self,
        api_method,
        *,
        http_verb="POST",
        files=None,
        data=None,
        params=None,
        json=None,
        headers=None,
        auth=None,
    ):
        self.calls.append(
            {
                "api_method": api_method,
                "http_verb": http_verb,
                "files": files,
                "data": data,
                "params": params,
                "json": json,
                "headers": headers,
                "auth": auth,
            }
        )
        body = self.responses.pop(0) if self.responses else {}
        return RecordingSlackResponse(body)


class WebApiHistoryTests(unittest.TestCase):
    def test_strict_mock_mirrors_installed_sdk_signature(self):
        sdk = inspect.signature(BaseClient.api_call).parameters
        mock = inspect.signature(SignatureStrictClient.api_call).parameters
        self.assertEqual(list(mock), list(sdk))
        for name in ("http_verb", "params", "files", "data", "json", "headers", "auth"):
            self.assertEqual(mock[name].kind, sdk[name].kind, name)
        self.assertEqual(mock["http_verb"].default, sdk["http_verb"].default)
        self.assertFalse(any(p.kind is inspect.Parameter.VAR_KEYWORD for p in mock.values()))

    def test_real_sdk_signature_rejects_positional_params(self):
        with self.assertRaises(TypeError):
            BaseClient.api_call(object(), "conversations.history", {"channel": "C1"})

    def test_history_uses_get_with_query_params(self):
        client = SignatureStrictClient([{"messages": [{"ts": "100.1", "text": "hi"}], "response_metadata": {}}])
        history = WebApiHistory(client)
        page = history.history("C1", oldest="99.0", cursor=None)
        self.assertEqual([m.ts for m in page.messages], ["100.1"])
        call = client.calls[0]
        self.assertEqual(call["api_method"], "conversations.history")
        self.assertEqual(call["http_verb"], "GET")
        self.assertEqual(call["params"], {"channel": "C1", "limit": 200, "inclusive": True, "oldest": "99.0"})
        self.assertIsNone(call["files"])
        self.assertIsNone(call["data"])
        self.assertIsNone(call["json"])

    def test_replies_uses_get_with_query_params(self):
        client = SignatureStrictClient([{"messages": [{"ts": "90.5", "thread_ts": "90.5", "text": "root"}]}])
        history = WebApiHistory(client)
        page = history.replies("C1", "90.5", oldest=None, cursor="abc")
        self.assertEqual([m.ts for m in page.messages], ["90.5"])
        call = client.calls[0]
        self.assertEqual(call["api_method"], "conversations.replies")
        self.assertEqual(call["http_verb"], "GET")
        self.assertEqual(call["params"], {"channel": "C1", "ts": "90.5", "limit": 200, "cursor": "abc"})

    def test_history_pagination_carries_next_cursor(self):
        client = SignatureStrictClient(
            [
                {"messages": [{"ts": "100.1"}], "response_metadata": {"next_cursor": "c2"}},
                {"messages": [{"ts": "100.2"}], "response_metadata": {"next_cursor": ""}},
            ]
        )
        history = WebApiHistory(client)
        first = history.history("C1", oldest=None, cursor=None)
        second = history.history("C1", oldest=None, cursor=first.next_cursor)
        self.assertTrue(first.has_more)
        self.assertEqual(first.next_cursor, "c2")
        self.assertFalse(second.has_more)
        self.assertIsNone(second.next_cursor)
        self.assertNotIn("cursor", client.calls[0]["params"])
        self.assertEqual(client.calls[1]["params"]["cursor"], "c2")

    def test_every_call_is_a_get(self):
        client = SignatureStrictClient([{"messages": []}, {"messages": []}])
        history = WebApiHistory(client)
        history.history("C1", oldest=None, cursor=None)
        history.replies("C1", "1.0", oldest=None, cursor=None)
        self.assertEqual({call["http_verb"] for call in client.calls}, {"GET"})
        self.assertTrue(all(isinstance(call["params"], dict) for call in client.calls))

    def test_sdk_error_from_real_exception_shape_is_classified(self):
        from slack_sdk.errors import SlackApiError as SdkError

        class Response:
            def __init__(self):
                self.status_code = 500
                self.headers = {}

        client = SignatureStrictClient([])

        def raise_error(*args, **kwargs):
            raise SdkError("server_error", response=Response())

        client.api_call = raise_error
        history = WebApiHistory(client)
        with self.assertRaises(SlackApiError) as raised:
            history.history("C1", oldest=None, cursor=None)
        self.assertTrue(raised.exception.transient)


class PollerOverWebApiTests(unittest.TestCase):
    def test_poller_paginates_history_through_get_calls(self):
        from bridge.history import HistoryPoller

        client = SignatureStrictClient(
            [
                {"messages": [{"ts": "100.1"}], "response_metadata": {"next_cursor": "p1"}},
                {"messages": [{"ts": "100.2"}], "response_metadata": {"next_cursor": "p2"}},
                {"messages": [{"ts": "100.3"}], "response_metadata": {"next_cursor": ""}},
            ]
        )
        sleep_calls = []
        poller = HistoryPoller(WebApiHistory(client), sleep=sleep_calls.append)
        found, checkpoint = poller.poll("C1", roots=(), checkpoint="99.000000")
        self.assertEqual([m.ts for m in found], ["100.1", "100.2", "100.3"])
        self.assertEqual(checkpoint, "100.300000")
        self.assertEqual(sleep_calls, [])
        history_calls = [c for c in client.calls if c["api_method"] == "conversations.history"]
        self.assertEqual([c["http_verb"] for c in history_calls], ["GET", "GET", "GET"])
        self.assertEqual([c["params"].get("cursor") for c in history_calls], [None, "p1", "p2"])

    def test_poller_paginates_replies_through_get_calls(self):
        from bridge.history import HistoryPoller

        client = SignatureStrictClient(
            [
                {"messages": [{"ts": "90.5", "thread_ts": "90.5"}], "response_metadata": {"next_cursor": "r2"}},
                {"messages": [{"ts": "91.0", "thread_ts": "90.5"}], "response_metadata": {"next_cursor": ""}},
            ]
        )
        poller = HistoryPoller(WebApiHistory(client), sleep=lambda _: None)
        found, _ = poller.poll("C1", roots=("90.5",), checkpoint="90.000000")
        self.assertEqual([m.ts for m in found], ["90.5", "91.0"])
        reply_calls = [c for c in client.calls if c["api_method"] == "conversations.replies"]
        self.assertEqual(len(reply_calls), 2)
        self.assertTrue(all(c["http_verb"] == "GET" for c in client.calls))
        self.assertEqual([c["params"].get("cursor") for c in reply_calls], [None, "r2"])
