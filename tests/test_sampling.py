"""MCP sampling: Sampler, StdioTransport, and the blackbox_sample
tool, all against a fake client transport — no real model needed."""

import io
import json
import os
import tempfile
import unittest

from blackbox.mcp_server import MCPServer
from blackbox.replay import load_records
from blackbox.sampling import (Sampler, SamplingDeclinedError, SamplingError,
                               SamplingNotSupportedError, StdioTransport,
                               sampling_params)
from blackbox.verify import verify

SAMPLE_RESULT = {
    "model": "test-model",
    "stopReason": "endTurn",
    "role": "assistant",
    "content": {"type": "text", "text": "The session looks clean."},
}


class FakeTransport:
    """A fake MCP client: answers sampling/createMessage with a canned
    result, or raises the error it was given. Records every request."""

    def __init__(self, result=None, error=None):
        self.result = result if result is not None else SAMPLE_RESULT
        self.error = error
        self.requests = []

    def request(self, method, params):
        self.requests.append((method, params))
        if self.error is not None:
            raise self.error
        return self.result


def _messages():
    return [{"role": "user", "content": "Summarise this session."}]


class SamplerTest(unittest.TestCase):
    def test_sample_returns_text_model_and_stop_reason(self):
        sampler = Sampler(FakeTransport())
        result = sampler.sample(_messages())
        self.assertEqual(result.text, "The session looks clean.")
        self.assertEqual(result.model, "test-model")
        self.assertEqual(result.stop_reason, "endTurn")
        self.assertEqual(result.role, "assistant")

    def test_sample_sends_spec_params(self):
        transport = FakeTransport()
        sampler = Sampler(transport)
        sampler.sample(
            _messages(),
            model_preferences={"hints": [{"name": "fast"}],
                               "costPriority": 0.8},
            system_prompt="Be brief.",
            include_context="thisServer",
            temperature=0.5,
            max_tokens=256,
            stop_sequences=["STOP"])
        self.assertEqual(len(transport.requests), 1)
        method, params = transport.requests[0]
        self.assertEqual(method, "sampling/createMessage")
        self.assertEqual(params["messages"], [
            {"role": "user",
             "content": {"type": "text", "text": "Summarise this session."}}])
        self.assertEqual(params["modelPreferences"],
                         {"hints": [{"name": "fast"}], "costPriority": 0.8})
        self.assertEqual(params["systemPrompt"], "Be brief.")
        self.assertEqual(params["includeContext"], "thisServer")
        self.assertEqual(params["temperature"], 0.5)
        self.assertEqual(params["maxTokens"], 256)
        self.assertEqual(params["stopSequences"], ["STOP"])

    def test_sample_defaults_to_max_tokens_1024(self):
        transport = FakeTransport()
        Sampler(transport).sample(_messages())
        self.assertEqual(transport.requests[0][1]["maxTokens"], 1024)

    def test_sample_normalises_string_content(self):
        transport = FakeTransport()
        Sampler(transport).sample(
            [{"role": "assistant", "content": "Got it."}])
        messages = transport.requests[0][1]["messages"]
        self.assertEqual(messages, [{"role": "assistant", "content": {
            "type": "text", "text": "Got it."}}])

    def test_sample_redacts_secrets_before_sending(self):
        transport = FakeTransport()
        sampler = Sampler(transport)
        sampler.sample(
            [{"role": "user",
              "content": "My key is sk-abcdefghijklmnopqrst, analyse this."}],
            system_prompt="Bearer abcdefghijklmnopqrstuvwxyz0123456789")
        sent = transport.requests[0][1]
        text = sent["messages"][0]["content"]["text"]
        self.assertNotIn("sk-abcdefghijklmnopqrst", text)
        self.assertIn("[REDACTED]", text)
        self.assertNotIn("abcdefghijklmnopqrstuvwxyz0123456789",
                         sent["systemPrompt"])
        self.assertIn("[REDACTED]", sent["systemPrompt"])

    def test_sample_unsupported_propagates(self):
        sampler = Sampler(FakeTransport(
            error=SamplingNotSupportedError("no sampling here")))
        with self.assertRaises(SamplingNotSupportedError):
            sampler.sample(_messages())

    def test_sample_declined_propagates(self):
        sampler = Sampler(FakeTransport(
            error=SamplingDeclinedError("client refused")))
        with self.assertRaises(SamplingDeclinedError):
            sampler.sample(_messages())

    def test_sample_or_none_returns_none_on_decline(self):
        sampler = Sampler(FakeTransport(
            error=SamplingDeclinedError("client refused")))
        self.assertIsNone(sampler.sample_or_none(_messages()))

    def test_sample_or_none_returns_none_when_unsupported(self):
        sampler = Sampler(FakeTransport(
            error=SamplingNotSupportedError("no sampling here")))
        self.assertIsNone(sampler.sample_or_none(_messages()))

    def test_sample_or_none_still_returns_result_on_success(self):
        sampler = Sampler(FakeTransport())
        result = sampler.sample_or_none(_messages())
        self.assertEqual(result.text, "The session looks clean.")

    def test_sample_rejects_empty_messages(self):
        with self.assertRaises(ValueError):
            Sampler(FakeTransport()).sample([])

    def test_sample_rejects_bad_role(self):
        with self.assertRaises(ValueError):
            Sampler(FakeTransport()).sample(
                [{"role": "system", "content": "hi"}])

    def test_sample_rejects_bad_content(self):
        with self.assertRaises(ValueError):
            Sampler(FakeTransport()).sample(
                [{"role": "user", "content": {"type": "image"}}])

    def test_sample_rejects_bad_max_tokens(self):
        sampler = Sampler(FakeTransport())
        for bad in (0, -5, "1024", 1.5, True):
            with self.assertRaises(ValueError, msg="max_tokens=%r" % (bad,)):
                sampler.sample(_messages(), max_tokens=bad)

    def test_sample_rejects_bad_include_context(self):
        with self.assertRaises(ValueError):
            Sampler(FakeTransport()).sample(
                _messages(), include_context="everywhere")

    def test_sample_rejects_bad_priority(self):
        with self.assertRaises(ValueError):
            Sampler(FakeTransport()).sample(
                _messages(), model_preferences={"costPriority": 1.5})

    def test_sample_rejects_bad_temperature(self):
        with self.assertRaises(ValueError):
            Sampler(FakeTransport()).sample(
                _messages(), temperature=-0.5)

    def test_sample_rejects_non_text_result(self):
        sampler = Sampler(FakeTransport(result={
            "model": "test-model", "stopReason": "endTurn",
            "content": {"type": "image", "data": "abcd"}}))
        with self.assertRaises(SamplingError):
            sampler.sample(_messages())

    def test_sample_rejects_non_object_result(self):
        sampler = Sampler(FakeTransport(result="not a dict"))
        with self.assertRaises(SamplingError):
            sampler.sample(_messages())

    def test_nothing_sent_when_arguments_invalid(self):
        transport = FakeTransport()
        with self.assertRaises(ValueError):
            Sampler(transport).sample([])
        self.assertEqual(transport.requests, [])

    def test_sampling_params_matches_what_sample_sends(self):
        # The shared construction behind Sampler.sample() and
        # the summarize_sample prompt: same params, redacted,
        # defaults applied, optionals present only when given.
        kwargs = {"model_preferences": {"hints": [{"name": "fast"}],
                                        "costPriority": 0.8},
                  "system_prompt": "Be brief.",
                  "include_context": "thisServer",
                  "temperature": 0.5, "max_tokens": 256,
                  "stop_sequences": ["STOP"]}
        params = sampling_params(_messages(), **kwargs)
        transport = FakeTransport()
        Sampler(transport).sample(_messages(), **kwargs)
        self.assertEqual(transport.requests,
                         [("sampling/createMessage", params)])
        self.assertEqual(sampling_params(_messages()),
                         {"messages": [{"role": "user", "content": {
                             "type": "text",
                             "text": "Summarise this session."}}],
                          "maxTokens": 1024})

    def test_sampling_params_rejects_bool_and_nonfinite(self):
        # A boolean is not a temperature or a priority, and a
        # non-finite temperature is not a setting a client
        # could honour — the same tightening the other
        # preview prompts apply to their numeric arguments.
        for kwargs in ({"temperature": True},
                       {"temperature": float("inf")},
                       {"temperature": float("nan")},
                       {"model_preferences":
                        {"costPriority": True}}):
            with self.assertRaises(ValueError, msg=repr(kwargs)):
                sampling_params(_messages(), **kwargs)
            transport = FakeTransport()
            with self.assertRaises(ValueError, msg=repr(kwargs)):
                Sampler(transport).sample(_messages(), **kwargs)
            self.assertEqual(transport.requests, [])


class StdioTransportTest(unittest.TestCase):
    def _transport_with_reply(self, reply):
        stdin = io.StringIO(json.dumps(reply) + "\n")
        stdout = io.StringIO()
        return StdioTransport(stdin, stdout), stdout

    def test_request_writes_jsonrpc_and_returns_result(self):
        transport, stdout = self._transport_with_reply(
            {"jsonrpc": "2.0", "id": 1, "result": SAMPLE_RESULT})
        result = transport.request("sampling/createMessage",
                                   {"messages": _messages(), "maxTokens": 10})
        sent = json.loads(stdout.getvalue().strip())
        self.assertEqual(sent["jsonrpc"], "2.0")
        self.assertEqual(sent["id"], 1)
        self.assertEqual(sent["method"], "sampling/createMessage")
        self.assertEqual(sent["params"]["maxTokens"], 10)
        self.assertEqual(result, SAMPLE_RESULT)

    def test_request_ids_increment(self):
        stdin = io.StringIO(
            json.dumps({"jsonrpc": "2.0", "id": 1, "result": {}}) + "\n"
            + json.dumps({"jsonrpc": "2.0", "id": 2, "result": {}}) + "\n")
        stdout = io.StringIO()
        transport = StdioTransport(stdin, stdout)
        transport.request("sampling/createMessage", {})
        transport.request("sampling/createMessage", {})
        ids = [json.loads(line)["id"]
               for line in stdout.getvalue().splitlines()]
        self.assertEqual(ids, [1, 2])

    def test_method_not_found_is_not_supported(self):
        transport, _ = self._transport_with_reply(
            {"jsonrpc": "2.0", "id": 1,
             "error": {"code": -32601, "message": "Method not found"}})
        with self.assertRaises(SamplingNotSupportedError):
            transport.request("sampling/createMessage", {})

    def test_other_error_is_declined(self):
        transport, _ = self._transport_with_reply(
            {"jsonrpc": "2.0", "id": 1,
             "error": {"code": -32602, "message": "Sampling declined"}})
        with self.assertRaises(SamplingDeclinedError):
            transport.request("sampling/createMessage", {})

    def test_notification_before_response_is_queued_not_lost(self):
        lines = [
            {"jsonrpc": "2.0", "method": "notifications/progress",
             "params": {"progress": 1}},
            {"jsonrpc": "2.0", "id": 1, "result": SAMPLE_RESULT},
        ]
        stdin = io.StringIO("\n".join(json.dumps(l) for l in lines) + "\n")
        stdout = io.StringIO()
        transport = StdioTransport(stdin, stdout)
        result = transport.request("sampling/createMessage", {})
        self.assertEqual(result, SAMPLE_RESULT)
        self.assertEqual(len(transport.pending), 1)
        queued = json.loads(transport.pending[0])
        self.assertEqual(queued["method"], "notifications/progress")
        # The main loop reads queued lines first.
        self.assertEqual(json.loads(transport.next_line())["method"],
                         "notifications/progress")
        self.assertEqual(transport.pending, [])

    def test_eof_while_waiting_is_an_error(self):
        stdin = io.StringIO("")
        stdout = io.StringIO()
        transport = StdioTransport(stdin, stdout)
        with self.assertRaises(SamplingError):
            transport.request("sampling/createMessage", {})

    def test_invalid_json_line_is_an_error(self):
        stdin = io.StringIO("this is not json\n")
        stdout = io.StringIO()
        transport = StdioTransport(stdin, stdout)
        with self.assertRaises(SamplingError):
            transport.request("sampling/createMessage", {})


def _request(msg_id, method, params=None):
    msg = {"jsonrpc": "2.0", "id": msg_id, "method": method}
    if params is not None:
        msg["params"] = params
    return msg


class MCPServerSamplingTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "run.jsonl")
        self.server = MCPServer(self.path, task="sampling test",
                                sampler=Sampler(FakeTransport()))

    def tearDown(self):
        try:
            self.server.close()
        except Exception:
            pass
        self.tmp.cleanup()

    def _init(self):
        self.server.handle_message(
            _request(1, "initialize", {"protocolVersion": "2024-11-05"}))

    def test_sample_tool_lists(self):
        self._init()
        response = self.server.handle_message(_request(2, "tools/list"))
        names = [t["name"] for t in response["result"]["tools"]]
        self.assertIn("blackbox_sample", names)

    def test_sample_tool_returns_sampled_text(self):
        self._init()
        response = self.server.handle_message(_request(
            2, "tools/call",
            {"name": "blackbox_sample",
             "arguments": {"messages": _messages()}}))
        self.assertFalse(response["result"]["isError"])
        self.assertEqual(response["result"]["content"][0]["text"],
                         "The session looks clean.")

    def test_sample_tool_records_a_model_call(self):
        self._init()
        self.server.handle_message(_request(
            2, "tools/call",
            {"name": "blackbox_sample",
             "arguments": {"messages": _messages()}}))
        self.server.close()
        records = load_records(self.path)
        model_calls = [r for r in records if r["type"] == "model_call"]
        self.assertEqual(len(model_calls), 1)
        self.assertEqual(model_calls[0]["payload"]["model"], "test-model")
        self.assertEqual(model_calls[0]["payload"]["text"],
                         "The session looks clean.")
        self.assertEqual(model_calls[0]["payload"]["stop_reason"],
                         "endTurn")
        self.assertTrue(verify(self.path)["ok"])

    def test_sample_tool_without_sampler_is_an_error(self):
        server = MCPServer(os.path.join(self.tmp.name, "other.jsonl"),
                           sampler=None)
        try:
            server.handle_message(
                _request(1, "initialize",
                         {"protocolVersion": "2024-11-05"}))
            response = server.handle_message(_request(
                2, "tools/call",
                {"name": "blackbox_sample",
                 "arguments": {"messages": _messages()}}))
            self.assertTrue(response["result"]["isError"])
            self.assertIn("not supported",
                          response["result"]["content"][0]["text"])
        finally:
            server.close()

    def test_sample_tool_declined_is_an_error_not_a_crash(self):
        server = MCPServer(
            os.path.join(self.tmp.name, "declined.jsonl"),
            sampler=Sampler(FakeTransport(
                error=SamplingDeclinedError("client refused"))))
        try:
            server.handle_message(
                _request(1, "initialize",
                         {"protocolVersion": "2024-11-05"}))
            response = server.handle_message(_request(
                2, "tools/call",
                {"name": "blackbox_sample",
                 "arguments": {"messages": _messages()}}))
            self.assertTrue(response["result"]["isError"])
            self.assertIn("declined",
                          response["result"]["content"][0]["text"])
        finally:
            server.close()

    def test_sample_tool_missing_messages_is_an_error(self):
        self._init()
        response = self.server.handle_message(_request(
            2, "tools/call",
            {"name": "blackbox_sample", "arguments": {}}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_sample_tool_accepts_wire_names(self):
        self._init()
        response = self.server.handle_message(_request(
            2, "tools/call",
            {"name": "blackbox_sample",
             "arguments": {"messages": _messages(),
                           "systemPrompt": "Be brief.",
                           "maxTokens": 64}}))
        self.assertFalse(response["result"]["isError"])
        transport = self.server.sampler._transport
        _, params = transport.requests[0]
        self.assertEqual(params["systemPrompt"], "Be brief.")
        self.assertEqual(params["maxTokens"], 64)

    def _prompt_sample(self, msg_id, arguments, server=None):
        response = (server or self.server).handle_message(_request(
            msg_id, "prompts/get",
            {"name": "summarize_sample", "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_sample_preview(self):
        self._init()
        with open(self.path, "rb") as f:
            before = f.read()
        arguments = {
            "messages": [{"role": "user",
                          "content": "My key is "
                                     "sk-abcdefghijklmnopqrst, "
                                     "analyse this."},
                         {"role": "assistant",
                          "content": {"type": "text",
                                      "text": "Got it."}}],
            "system_prompt": "Be brief.",
            "model_preferences": {"hints": [{"name": "fast"}],
                                  "costPriority": 0.8},
            "max_tokens": 256, "include_context": "thisServer",
            "temperature": 0.5, "stop_sequences": ["STOP"]}
        text = self._prompt_sample(2, arguments)
        self.assertIn("nothing has been sampled", text)
        self.assertIn("Sample preview: 2 messages, "
                      "max_tokens 256, system_prompt given, "
                      "model_preferences given, "
                      "include_context thisServer, "
                      "temperature 0.5, 1 stop sequence", text)
        self.assertIn("do not report a completion", text)
        # The secret is redacted in the preview, as sent.
        self.assertNotIn("sk-abcdefghijklmnopqrst", text)
        self.assertIn("[REDACTED]", text)
        # Asking sampled and recorded nothing.
        transport = self.server.sampler._transport
        self.assertEqual(transport.requests, [])
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), before)
        preview = json.loads(text.split(
            "Request that would be sent:\n", 1)[1])
        self.assertEqual(preview["method"],
                         "sampling/createMessage")
        # Sampling the same arguments through the tool (wire
        # names) sends exactly the previewed params, and
        # records the model_call the preview said it would.
        response = self.server.handle_message(_request(
            3, "tools/call",
            {"name": "blackbox_sample",
             "arguments": {
                 "messages": arguments["messages"],
                 "systemPrompt": "Be brief.",
                 "modelPreferences":
                     arguments["model_preferences"],
                 "maxTokens": 256,
                 "includeContext": "thisServer",
                 "temperature": 0.5,
                 "stopSequences": ["STOP"]}}))
        self.assertFalse(response["result"]["isError"])
        self.assertEqual(transport.requests,
                         [("sampling/createMessage",
                           preview["params"])])
        self.server.close()
        records = load_records(self.path)
        self.assertEqual([r["type"] for r in records],
                         ["model_call", "summary"])
        self.assertTrue(verify(self.path)["ok"])

    def test_prompts_get_summarize_sample_defaults_no_sampler(self):
        # The preview works with no sampling client attached:
        # it proves neither support nor a decline, and the
        # defaults are the tool's (maxTokens 1024, no
        # optional settings).
        server = MCPServer(os.path.join(self.tmp.name, "bare.jsonl"),
                           sampler=None)
        try:
            server.handle_message(
                _request(1, "initialize",
                         {"protocolVersion": "2024-11-05"}))
            text = self._prompt_sample(
                2, {"messages": _messages()}, server=server)
            self.assertIn("Sample preview: 1 message, "
                          "max_tokens 1024", text)
            preview = json.loads(text.split(
                "Request that would be sent:\n", 1)[1])
            self.assertEqual(preview["params"],
                             sampling_params(_messages()))
        finally:
            server.close()
        records = load_records(os.path.join(self.tmp.name,
                                            "bare.jsonl"))
        self.assertEqual([r["type"] for r in records], ["summary"])

    def test_prompts_get_summarize_sample_rejects_bad(self):
        self._init()
        with open(self.path, "rb") as f:
            before = f.read()
        good = {"messages": _messages()}
        for arguments in (
                {}, {"messages": None}, {"messages": []},
                {"messages": "hi"},
                {"messages": [{"role": "system",
                               "content": "hi"}]},
                {"messages": [{"role": "user",
                               "content": {"type": "image"}}]},
                dict(good, system_prompt=42),
                dict(good, model_preferences=[]),
                dict(good, model_preferences={"costPriority": 1.5}),
                dict(good, model_preferences={"costPriority": True}),
                dict(good, model_preferences={"hints": [{"name": 1}]}),
                dict(good, max_tokens=0), dict(good, max_tokens=-1),
                dict(good, max_tokens=1.5),
                dict(good, max_tokens=True),
                dict(good, max_tokens="256"),
                dict(good, include_context="everywhere"),
                dict(good, temperature=-0.5),
                dict(good, temperature=True),
                dict(good, temperature=float("inf")),
                dict(good, temperature="warm"),
                dict(good, stop_sequences="STOP"),
                dict(good, stop_sequences=[1])):
            response = self.server.handle_message(_request(
                2, "prompts/get",
                {"name": "summarize_sample",
                 "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        # The tool rejects the same bad arguments before
        # sampling, even with no sampler attached.
        bare = MCPServer(os.path.join(self.tmp.name, "bare2.jsonl"),
                         sampler=None)
        try:
            bare.handle_message(_request(1, "initialize", {}))
            response = bare.handle_message(_request(
                2, "tools/call",
                {"name": "blackbox_sample",
                 "arguments": {"messages": _messages(),
                               "temperature": True}}))
            self.assertEqual(response["error"]["code"], -32602)
        finally:
            bare.close()
        transport = self.server.sampler._transport
        self.assertEqual(transport.requests, [])
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), before)

    def test_prompts_get_summarize_sample_sqlite_store(self):
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path)
        try:
            server.handle_message(_request(1, "initialize", {}))
            text = self._prompt_sample(
                2, {"messages": _messages()}, server=server)
            self.assertIn('"maxTokens": 1024', text)
        finally:
            server.close()
        # Only the summary was written, on close.
        records = load_records(db_path)
        self.assertEqual([r["type"] for r in records], ["summary"])
        self.assertTrue(verify(db_path)["ok"])


if __name__ == "__main__":
    unittest.main()
