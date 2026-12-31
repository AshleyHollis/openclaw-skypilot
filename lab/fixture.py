"""Loopback, deterministic model for a synthetic calculator project. No API key."""
import json
import re
import subprocess
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import uuid4

TEST = "node --test sum.test.cjs && hostname && id -u"
EXPECTED = "module.exports = (a, b) => a + b;"
UNFIXED = "module.exports = (a, b) => a - b;"


def worker_test_passed(text):
    lines = text.replace("\\n", "\n")
    return (re.search(r"\bpass 1\s*\n", lines) is not None
            and re.search(r"\boc-[a-f0-9]{26}-[a-z0-9-]+-head\s*\n1000\b", lines) is not None)


def answer(body):
    messages = body["messages"]
    # A resume notification can follow the actual user message.
    last = max((i for i, m in enumerate(messages) if m["role"] == "user"
                and "LAB_" in str(m["content"])), default=-1)
    if last == -1:
        return "Calculator fixture"
    prompt = str(messages[last]["content"])
    responses = [str(m["content"]) for m in messages[last:] if m["role"] == "tool"]
    tools = {t["function"]["name"]: t["function"]["parameters"].get("required", [])
             for t in body.get("tools", []) if "function" in t}
    prior = any("QUALIFIED_SUM_42" in str(m.get("content", "")) for m in messages[:last]
                if m["role"] == "assistant")
    repair = "LAB_REPAIR" in prompt
    verify = "LAB_VERIFY" in prompt
    interrupt = "LAB_INTERRUPT" in prompt
    step = len(responses)
    observation = responses[-1] if responses else ""
    passed = worker_test_passed(observation)
    print(json.dumps({"time": time.time(), "repair": repair, "verify": verify,
                      "step": step, "prior": prior, "interrupt": interrupt,
                      "hasOriginal": UNFIXED in observation,
                      "hasFix": EXPECTED in observation, "passed": passed,
                      "tools": {k: v for k, v in tools.items() if k in ("read", "edit", "exec")}}), flush=True)
    if interrupt:
        if not step:
            match = re.search(r"LAB_INTERRUPT ([a-f0-9]{32})\b", prompt)
            if not match:
                return "Missing synthetic interruption nonce."
            return "exec", {"command": f"printf 'uncheckpointed-{match[1]}\\n' >> interrupted.txt && sleep 90",
                            "timeoutSeconds": 120}
        return "The interruption probe returned. Check its actual tool result."
    if not (repair or verify):
        return "Calculator fixture"
    if step == 0:
        return "read", {"path": "sum.cjs"}
    if repair and step == 1:
        if UNFIXED not in observation:
            return "Expected the unmodified subtraction fixture."
        return "edit", {"path": "sum.cjs", "oldText": UNFIXED, "newText": EXPECTED}
    if (repair and step == 2) or (verify and step == 1 and EXPECTED in observation):
        return "exec", {"command": TEST}
    if passed:
        return ("QUALIFIED_SUM_42" if repair else "RESUMED_SUM_42" if prior else "No prior marker.") + (
            " The test passed on the worker under UID 1000.")
    return "Remote test or saved workspace verification failed."


def codex_answer(body):
    inputs = body.get("input", [])
    names = [t.get("name") for t in body.get("tools", [])]
    marker = max((n for n, i in enumerate(inputs) if isinstance(i, dict)
                  and i.get("role") == "user" and "LAB_CODEX" in str(i)), default=-1)
    outputs = [str(i.get("output")) for i in inputs[marker + 1:] if isinstance(i, dict)
               and i.get("type") in ("function_call_output", "custom_tool_call_output")]
    step = len(outputs)
    last = outputs[-1] if outputs else ""
    passed = worker_test_passed(last)
    print(json.dumps({"time": time.time(), "codex": True, "step": step, "passed": passed,
                      "tools": [n for n in names if n in ("exec_command", "apply_patch", "shell_command")],
                      "hasOriginal": UNFIXED in last, "hasFix": EXPECTED in last,
                      "prompt": marker >= 0, "error": "error" in last.lower(),
                      "failure": [v for v in ("denied", "sandbox", "no such file", "not permitted",
                                              "unsupported", "unknown tool", "approval", "not found")
                                  if v in last.lower()]}), flush=True)
    call_id = "call_" + uuid4().hex
    if marker >= 0 and step == 1 and UNFIXED in last and "apply_patch" in names:
        return {"type": "custom_tool_call", "name": "apply_patch", "call_id": call_id,
                "input": "*** Begin Patch\n*** Update File: sum.cjs\n@@\n-" + UNFIXED +
                         "\n+" + EXPECTED + "\n*** End Patch"}
    if marker >= 0 and (step in (0, 2) or (step == 1 and UNFIXED in last)):
        command = ["cat sum.cjs && hostname && id -u",
                   "sed -i 's/a - b/a + b/' sum.cjs && cat sum.cjs",
                   "cat sum.cjs && " + TEST][step]
        if "exec_command" in names:
            name, args = "exec_command", {"cmd": command}
        else:
            name, args = "shell_command", {"command": command}
        return {"type": "function_call", "call_id": call_id, "name": name, "arguments": json.dumps(args)}
    text = "CODEX_SUM_42" if passed and EXPECTED in last else "Fixture returned without a verified test."
    return {"type": "message", "id": "msg_" + uuid4().hex, "role": "assistant",
            "content": [{"type": "output_text", "text": text}]}


class Fixture(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        if self.path not in ("/v1/chat/completions", "/v1/responses"):
            return self.send_error(404)
        data = self.rfile.read(int(self.headers["Content-Length"]))
        if self.headers.get("Content-Encoding") == "zstd":
            data = subprocess.check_output(["zstd", "-dc"], input=data)
        body = json.loads(data)
        if self.path == "/v1/responses":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            rid = "resp_" + uuid4().hex
            reply = codex_answer(body)
            for event, fields in [
                ("response.created", {"response": {"id": rid}}),
                ("response.output_item.done", {"item": reply}),
                ("response.completed", {"response": {"id": rid, "usage": {
                    "input_tokens": 10, "output_tokens": 5, "total_tokens": 15}}}),
            ]:
                packet = json.dumps({"type": event, **fields})
                self.wfile.write(f"event: {event}\ndata: {packet}\n\n".encode())
            return
        result = answer(body)
        stop = "stop"
        if isinstance(result, tuple):
            name, args = result
            delta = {"tool_calls": [{"index": 0, "id": "call_" + uuid4().hex, "type": "function",
                                      "function": {"name": name, "arguments": json.dumps(args)}}]}
            stop = "tool_calls"
        else:
            delta = {"content": result}
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        core = {"id": "chatcmpl-" + uuid4().hex, "object": "chat.completion.chunk",
                "created": int(time.time()), "model": body["model"]}
        for chunk, reason in [({"role": "assistant"}, None), (delta, None), ({}, stop)]:
            event = {**core, "choices": [{"index": 0, "delta": chunk, "finish_reason": reason}]}
            self.wfile.write(b"data: " + json.dumps(event).encode() + b"\n\n")
        self.wfile.write(b"data: [DONE]\n\n")


if __name__ == "__main__":
    ThreadingHTTPServer(("127.0.0.1", 18444), Fixture).serve_forever()
