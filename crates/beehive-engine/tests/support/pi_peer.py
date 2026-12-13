#!/usr/bin/env python3
import json
import os
from pathlib import Path
import socket
import sys
import uuid


def send(event):
    print(json.dumps(event), flush=True)


def message(role, text):
    return {"role": role, "content": [{"type": "text", "text": text}]}


def fresh():
    return directory / (str(uuid.uuid4()) + ".jsonl")


def append(record):
    with session.open("a") as stream:
        stream.write(json.dumps(record) + "\n")


def tool(args):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.connect(os.environ["BEEHIVE_SESSION_SOCKET"])
        client.sendall((json.dumps(args) + "\n").encode())
        return json.loads(client.makefile().readline())


directory = Path(sys.argv[sys.argv.index("--session-dir") + 1])
session = fresh()
for line in sys.stdin:
    request = json.loads(line)
    command = request["type"]
    data = {}
    if command == "get_state":
        data = {"sessionFile": str(session), "sessionId": session.stem}
    elif command == "new_session":
        session = fresh()
    elif command == "get_entries":
        data = {"entries": []}
    elif command == "switch_session":
        session = Path(request["sessionPath"])
        assert session.is_file()
        assert json.loads(session.read_text().splitlines()[0])["cwd"] == os.getcwd()
    elif command == "get_available_models":
        data = {"models": [{"provider": "local", "id": "test"}]}
    elif command == "set_model":
        assert request["provider"] == "local" and request["modelId"] == "test"
    elif command == "compact":
        assert request["customInstructions"] == "keep this"
        data = {"tokensBefore": 400, "estimatedTokensAfter": 100}
    elif command == "prompt":
        prompt = request["message"]
        send({"type": "response", "command": command, "id": request["id"], "success": True, "data": {"disposition": "started"}})
        if not session.exists():
            append({"type": "session", "version": 3, "id": session.stem, "cwd": "/previous-worker"})
        entries = [json.loads(line) for line in session.read_text().splitlines()]
        count = len([e for e in entries if e.get("type") == "message"])
        append({"type": "message", "message": message("user", prompt)})
        send({"type": "message_end", "message": message("user", prompt)})
        if prompt == "interrupt":
            assert tool({"tool_intent": {"toolName": "operation", "toolCallId": "job-1"}})["recorded"]
            send({"type": "tool_execution_start", "toolName": "operation", "toolCallId": "job-1", "args": {"id": "one"}})
            send({"type": "tool_execution_end", "toolName": "operation", "toolCallId": "job-1", "result": "success"})
            sys.exit(3)
        if "Original wakeup input:\ninterrupt" in prompt:
            assert count > 0
            assert 'job-1' in prompt
            result = "recovered from prior checkpoint"
        elif prompt == "delegate":
            child = tool({"operation": "create"})["session_id"]
            assert tool({"operation": "send", "session_id": child, "text": "child work"})["staged"]
            assert tool({"operation": "wait"})["staged"]
            result = "waiting"
        else:
            result = f"{count}:{prompt}"
        reply = message("assistant", result)
        append({"type": "message", "message": reply})
        send({"type": "message_end", "message": reply})
        send({"type": "agent_end", "willRetry": False})
        send({"type": "agent_settled", "aborted": False})
        continue
    else:
        raise ValueError(command)
    send({"type": "response", "command": command, "id": request["id"], "success": True, "data": data})
