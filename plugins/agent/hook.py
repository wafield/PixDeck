#!/usr/bin/env python3
"""hook.py — Antigravity lifecycle hook entrypoint for PixDeck agent monitor.

Reads a JSON hook payload from stdin, maps the event to an agent session state
("idle", "busy", or "blocked"), atomically updates
~/.gemini/antigravity/.pixdeck_agent_state.json, optionally publishes the
aggregated host snapshot (including subagent IDs) to MQTT for a remote PixDeck
instance (e.g. on a NAS), and writes the expected hook response JSON to stdout.
Pure Python standard library.
"""

from __future__ import annotations

import glob
import json
import os
import socket
import sys
import time
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import pixbar_mqtt as mq

STATE_PATH = Path.home() / ".gemini" / "antigravity" / ".pixdeck_agent_state.json"
MQTT_CONFIG_PATH = Path.home() / ".gemini" / "antigravity" / ".pixdeck_agent_mqtt.json"
BRAIN_DIR = Path.home() / ".gemini" / "antigravity" / "brain"
SESSION_TTL_SECONDS = 900
ERROR_TERMINATION_REASONS = {
    "ERROR",
    "MAX_INVOCATIONS",
    "MAX_FORCED_INVOCATIONS",
    "MAX_TOKEN_BUDGET_EXCEEDED",
}


def map_hook_event(payload: dict[str, Any]) -> str:
    """Map an Antigravity hook event payload to 'idle', 'busy', or 'blocked'."""
    event = str(payload.get("hookEventName") or "")
    if event == "SessionStart":
        return "idle"
    if event == "PreInvocation":
        return "busy"
    if event == "PreToolUse":
        tool_name = str(payload.get("toolName") or "")
        if tool_name and tool_name != "ask_question":
            return "busy"
        return "blocked"
    if event == "PostToolUse":
        return "blocked" if payload.get("error") else "busy"
    if event == "Stop":
        reason = str(payload.get("terminationReason") or "")
        if payload.get("error") or reason in ERROR_TERMINATION_REASONS:
            return "blocked"
        return "idle"
    return "idle"


def hook_response_for_event(event: str) -> str:
    """Return the JSON stdout response expected by Antigravity for an event."""
    if event in {"PreToolUse", "Stop"}:
        return '{"decision":"allow"}'
    return "{}"


def load_state(path: Path = STATE_PATH) -> dict[str, Any]:
    """Load persisted hook session states, returning an empty structure on error."""
    if not path.is_file():
        return {"sessions": {}}
    try:
        data = json.loads(path.read_text(encoding="utf-8", errors="replace"))
        if not isinstance(data, dict):
            return {"sessions": {}}
        sessions = data.get("sessions")
        return {"sessions": sessions if isinstance(sessions, dict) else {}}
    except (OSError, json.JSONDecodeError):
        return {"sessions": {}}


def save_state(state: dict[str, Any], path: Path = STATE_PATH) -> None:
    """Atomically write state JSON with retries for Windows concurrent access."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.parent / f".pixdeck_agent_state.{os.getpid()}.{time.time_ns()}.tmp"
    tmp_path.write_text(json.dumps(state, indent=2), encoding="utf-8")
    try:
        for attempt in range(5):
            try:
                os.replace(tmp_path, path)
                return
            except OSError:
                if attempt == 4:
                    raise
                time.sleep(0.02)
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


def collect_subagents(brain_dir: Path = BRAIN_DIR) -> set[str]:
    """Collect registered subagent conversation IDs from Antigravity brain metadata."""
    sub_ids: set[str] = set()
    pattern = str(brain_dir / "*" / ".system_generated" / "subagents" / "*.json")
    for p in glob.glob(pattern):
        sub_ids.add(Path(p).stem)
        try:
            data = json.loads(Path(p).read_text(encoding="utf-8", errors="replace"))
            if isinstance(data, dict) and data.get("conversationId"):
                sub_ids.add(str(data["conversationId"]))
        except Exception:
            pass
    return sub_ids


def load_mqtt_config(config_path: Path = MQTT_CONFIG_PATH) -> dict[str, Any]:
    """Load MQTT broker config from environment variables with JSON file fallback."""
    cfg: dict[str, Any] = {}
    if config_path.is_file():
        try:
            loaded = json.loads(config_path.read_text(encoding="utf-8", errors="replace"))
            if isinstance(loaded, dict):
                cfg = dict(loaded)
        except Exception:
            cfg = {}
    host = os.environ.get("PIXDECK_MQTT_HOST") or cfg.get("host") or ""
    port_raw = os.environ.get("PIXDECK_MQTT_PORT") or cfg.get("port") or 1883
    try:
        port = int(port_raw)
    except (TypeError, ValueError):
        port = 1883
    user = os.environ.get("PIXDECK_MQTT_USER")
    if user is None:
        user = cfg.get("user") or ""
    password = os.environ.get("PIXDECK_MQTT_PASS")
    if password is None:
        password = cfg.get("pass") or ""
    agent_host = os.environ.get("PIXDECK_AGENT_HOST") or cfg.get("agent_host") or socket.gethostname()
    return {
        "host": str(host).strip(),
        "port": port,
        "user": str(user),
        "pass": str(password),
        "agent_host": str(agent_host).strip() or "pc",
    }


def publish_state_mqtt(state_payload: dict[str, Any], mqtt_cfg: dict[str, Any]) -> None:
    """Publish retained host agent state JSON to pixdeck/agent/state/<agent_host>."""
    host = mqtt_cfg.get("host") or ""
    if not host:
        return
    agent_host = mqtt_cfg.get("agent_host") or "pc"
    topic = f"pixdeck/agent/state/{agent_host}"
    pub = mq.MqttPublisher(
        host,
        int(mqtt_cfg.get("port") or 1883),
        client_id=f"pixdeck-hook-{agent_host}"[:23],
        username=mqtt_cfg.get("user") or None,
        password=mqtt_cfg.get("pass") or None,
        retain=True,
    )
    try:
        pub.publish(topic, json.dumps(state_payload, separators=(",", ":")), retain=True)
    finally:
        pub.close()


def handle_hook(
    raw_bytes: bytes | None = None,
    state_path: Path = STATE_PATH,
    mqtt_config_path: Path = MQTT_CONFIG_PATH,
    brain_dir: Path = BRAIN_DIR,
) -> str:
    """Process one Antigravity hook invocation and return the stdout JSON response."""
    event = ""
    try:
        if raw_bytes is None:
            raw_bytes = sys.stdin.buffer.read()
        raw_text = raw_bytes.decode("utf-8", errors="replace").strip()
        payload = json.loads(raw_text) if raw_text else {}
        if not isinstance(payload, dict):
            payload = {}
        event = str(payload.get("hookEventName") or "")
        conv_id = str(payload.get("conversationId") or "default")
        status = map_hook_event(payload)

        now = time.time()
        state = load_state(state_path)
        sessions: dict[str, dict[str, Any]] = {}
        for cid, entry in state.get("sessions", {}).items():
            if not isinstance(entry, dict):
                continue
            try:
                updated_at = float(entry.get("updatedAt", 0) or 0)
            except (TypeError, ValueError):
                continue
            if (now - updated_at) < SESSION_TTL_SECONDS:
                sessions[str(cid)] = entry

        sessions[conv_id] = {"status": status, "event": event, "updatedAt": now}
        save_state({"sessions": sessions}, state_path)

        mqtt_cfg = load_mqtt_config(mqtt_config_path)
        if mqtt_cfg.get("host"):
            sub_ids = sorted(collect_subagents(brain_dir))
            publish_state_mqtt(
                {
                    "host": mqtt_cfg["agent_host"],
                    "updatedAt": now,
                    "sessions": sessions,
                    "subagents": sub_ids,
                },
                mqtt_cfg,
            )
    except Exception:
        pass

    return hook_response_for_event(event)


def main() -> int:
    sys.stdout.write(handle_hook() + "\n")
    sys.stdout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
