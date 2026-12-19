"""Unit tests for PixDeck Agent monitor (Antigravity hooks + brain/Claude scanning)."""

import importlib.util
import json
import os
import sys
import tempfile
import threading
import time
import unittest
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import pixbar_core as core


def _load_module(name: str, rel_path: str):
    path = os.path.join(ROOT, rel_path)
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


hook = _load_module("pixdeck_agent_hook", os.path.join("plugins", "agent", "hook.py"))
agent_plugin = _load_module("pixdeck_agent_plugin", os.path.join("plugins", "agent", "plugin.py"))
weather_plugin = _load_module("pixdeck_weather_plugin", os.path.join("plugins", "weather", "plugin.py"))
stock_plugin = _load_module("pixdeck_stock_plugin", os.path.join("plugins", "stock", "plugin.py"))
sysmon_plugin = _load_module("pixdeck_sysmon_plugin", os.path.join("plugins", "sysmon", "plugin.py"))


class TestAgentHook(unittest.TestCase):
    def test_map_hook_event(self):
        self.assertEqual(hook.map_hook_event({"hookEventName": "SessionStart"}), "idle")
        self.assertEqual(hook.map_hook_event({"hookEventName": "PreInvocation"}), "busy")
        self.assertEqual(
            hook.map_hook_event({"hookEventName": "PreToolUse", "toolName": "ask_question"}),
            "blocked",
        )
        self.assertEqual(
            hook.map_hook_event({"hookEventName": "PreToolUse", "toolName": "read_file"}),
            "busy",
        )
        self.assertEqual(hook.map_hook_event({"hookEventName": "PostToolUse"}), "busy")
        self.assertEqual(
            hook.map_hook_event({"hookEventName": "PostToolUse", "error": "boom"}),
            "blocked",
        )
        self.assertEqual(hook.map_hook_event({"hookEventName": "Stop"}), "idle")
        self.assertEqual(
            hook.map_hook_event({"hookEventName": "Stop", "terminationReason": "ERROR"}),
            "blocked",
        )

    def test_handle_hook_utf8_chinese_and_atomic_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / ".pixdeck_agent_state.json"
            payload = {
                "hookEventName": "PostToolUse",
                "conversationId": "conv-123",
                "output": "中文输出测试 — 正常",
            }
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            resp = hook.handle_hook(raw_bytes=raw, state_path=state_path)
            self.assertEqual(resp, "{}")

            data = hook.load_state(state_path)
            self.assertIn("conv-123", data["sessions"])
            self.assertEqual(data["sessions"]["conv-123"]["status"], "busy")
            self.assertEqual(data["sessions"]["conv-123"]["event"], "PostToolUse")

            stop_raw = json.dumps(
                {"hookEventName": "Stop", "conversationId": "conv-123"}
            ).encode("utf-8")
            stop_resp = hook.handle_hook(raw_bytes=stop_raw, state_path=state_path)
            self.assertEqual(stop_resp, '{"decision":"allow"}')
            self.assertEqual(hook.load_state(state_path)["sessions"]["conv-123"]["status"], "idle")

    def test_handle_hook_prunes_expired_sessions(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / ".pixdeck_agent_state.json"
            old_ts = time.time() - hook.SESSION_TTL_SECONDS - 10
            hook.save_state(
                {"sessions": {"stale": {"status": "busy", "updatedAt": old_ts}}},
                path=state_path,
            )
            raw = json.dumps({"hookEventName": "PreInvocation", "conversationId": "fresh"}).encode("utf-8")
            hook.handle_hook(raw_bytes=raw, state_path=state_path)
            sessions = hook.load_state(state_path)["sessions"]
            self.assertNotIn("stale", sessions)
            self.assertIn("fresh", sessions)


class TestAgentPlugin(unittest.TestCase):
    def _make_transcript(self, brain_dir: Path, cid: str, mtime: float) -> None:
        log_file = brain_dir / cid / ".system_generated" / "logs" / "transcript.jsonl"
        log_file.parent.mkdir(parents=True, exist_ok=True)
        log_file.write_text('{"msg": 1}\n', encoding="utf-8")
        os.utime(log_file, (mtime, mtime))

    def test_antigravity_brain_and_subagent_exclusion(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            brain = root / "brain"
            state_path = root / ".pixdeck_agent_state.json"
            now = 1_700_000_000.0

            self._make_transcript(brain, "parent-1", now - 5)
            self._make_transcript(brain, "sub-1", now - 5)

            sub_meta = brain / "parent-1" / ".system_generated" / "subagents" / "sub-1.json"
            sub_meta.parent.mkdir(parents=True, exist_ok=True)
            sub_meta.write_text(json.dumps({"conversationId": "sub-1"}), encoding="utf-8")

            sessions, subs, busy, blocked = agent_plugin._scan_antigravity(
                now, brain_dir=str(brain), state_path=str(state_path)
            )
            self.assertEqual((sessions, subs, busy, blocked), (1, 1, True, False))

    def test_hook_idle_overrides_recent_transcript_mtime(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            brain = root / "brain"
            state_path = root / ".pixdeck_agent_state.json"
            now = 1_700_000_000.0

            self._make_transcript(brain, "parent-1", now - 1)
            hook.save_state(
                {"sessions": {"parent-1": {"status": "idle", "updatedAt": now - 1}}},
                path=state_path,
            )

            sessions, subs, busy, blocked = agent_plugin._scan_antigravity(
                now, brain_dir=str(brain), state_path=str(state_path)
            )
            self.assertEqual((sessions, subs, busy, blocked), (1, 0, False, False))

    def test_stale_busy_hook_downgrades_to_idle(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            brain = root / "brain"
            state_path = root / ".pixdeck_agent_state.json"
            now = 1_700_000_000.0

            hook.save_state(
                {
                    "sessions": {
                        "parent-1": {
                            "status": "busy",
                            "updatedAt": now - agent_plugin.BUSY_STALE - 5,
                        }
                    }
                },
                path=state_path,
            )

            sessions, subs, busy, blocked = agent_plugin._scan_antigravity(
                now, brain_dir=str(brain), state_path=str(state_path)
            )
            self.assertEqual((sessions, subs, busy, blocked), (1, 0, False, False))

    def test_render_variants(self):
        idle_zero = agent_plugin.render(0, 0, False, 0, 1)
        self.assertEqual(idle_zero["text"][0]["content"], "IDLE")
        self.assertEqual(idle_zero["text"][0]["color"], agent_plugin.GRAY)

        idle_one = agent_plugin.render(1, 0, False, 0, 1)
        self.assertEqual(idle_one["text"][0]["color"], agent_plugin.WHITE)

        busy_two = agent_plugin.render(2, 3, True, 2, 1)
        self.assertEqual(busy_two["text"][0]["color"], agent_plugin.GREEN)
        # 1 track line + 1 green scanner block + 3 yellow subagent dots = 5 draw ops
        self.assertEqual(len(busy_two["draw"]), 5)

        blocked_one = agent_plugin.render(1, 2, False, 0, 1, blocked=True)
        self.assertEqual(blocked_one["text"][0]["color"], agent_plugin.RED)
        self.assertEqual(blocked_one["draw"][1]["df"][-1], agent_plugin.RED)
        # 1 track + 1 red bar + 2 yellow subagent dots = 4 draw ops
        self.assertEqual(len(blocked_one["draw"]), 4)

    def test_source_filtering(self):
        with mock.patch.object(agent_plugin, "_scan_antigravity", return_value=(2, 1, True, False)) as ag, \
                mock.patch.object(agent_plugin, "_scan_claude", return_value=(1, 2, False, False)) as cl:
            self.assertEqual(agent_plugin.scan("antigravity"), (2, 1, True, False))
            self.assertEqual(ag.call_count, 1)
            self.assertEqual(cl.call_count, 0)

            self.assertEqual(agent_plugin.scan("claude"), (1, 2, False, False))
            self.assertEqual(cl.call_count, 1)

            self.assertEqual(agent_plugin.scan("auto"), (3, 3, True, False))


class TestCoreAndPinning(unittest.TestCase):
    def tearDown(self):
        core.configure_transport(mode="http")

    def test_weather_default_is_san_jose(self):
        self.assertEqual(
            weather_plugin.OPTIONS[0]["default"],
            "37.33939|-121.89496|San Jose, California, United States",
        )

    def test_switch_diy_app_http_and_mqtt_and_delete(self):
        class _FakeResp:
            def __enter__(self):
                return self
            def __exit__(self, *a):
                return False
            def read(self):
                return b'{"code":200}'

        with mock.patch("urllib.request.urlopen", return_value=_FakeResp()) as uo:
            core.switch_diy_app("192.168.1.9", "matrixclock")
            req = uo.call_args[0][0]
            self.assertEqual(req.full_url, "http://192.168.1.9/api/switchDiyApp?name=matrixclock")
            self.assertEqual(req.get_method(), "POST")

        pub_calls = []
        class _FakePub:
            def publish(self, topic, payload, retain=None):
                pub_calls.append((topic, payload, retain))
            def close(self):
                pass

        core._transport.update({"mode": "mqtt", "publisher": _FakePub(), "prefix": "ulanzi_2c9d"})
        core.switch_diy_app("192.168.1.9", "agent")
        core.delete_app("192.168.1.9", "agent")
        self.assertEqual(
            pub_calls,
            [
                ("ulanzi_2c9d/switchDiyApp", '{"name": "agent"}', False),
                ("ulanzi_2c9d/custom/agent", "{}", None),
            ],
        )

    def test_agent_auto_dismiss_idle_never_pushes(self):
        with mock.patch.object(agent_plugin, "scan", return_value=(1, 0, False, False)), \
                mock.patch.object(agent_plugin.core, "push") as push_m, \
                mock.patch.object(agent_plugin.core, "switch_diy_app") as sw_m:
            agent_plugin.run_loop(
                "192.168.1.9", 1, once=True, log=lambda *a: None,
                options={"source": "auto", "auto_dismiss": "1"},
            )
            push_m.assert_not_called()
            sw_m.assert_not_called()

    def test_agent_auto_dismiss_lifecycle_transitions(self):
        # POLL_EVERY = 5 -> ticks 0..4 idle, 5..9 busy, 10..14 blocked, 15..19 idle
        states = [
            (1, 0, False, False),  # tick 0: initial idle
            (1, 0, True, False),   # tick 5: becomes busy
            (1, 0, False, True),   # tick 10: becomes blocked
            (1, 0, False, False),  # tick 15: back to idle -> dismiss
        ]
        idx = [0]
        def fake_scan(_src):
            val = states[min(idx[0], len(states) - 1)]
            idx[0] += 1
            return val

        stop = threading.Event()
        pushed = []
        switched = []
        deleted = []

        original_wait = stop.wait
        tick_count = [0]
        def fast_wait(_t):
            tick_count[0] += 1
            if tick_count[0] >= 16:
                stop.set()
                return True
            return False

        with mock.patch.object(agent_plugin, "scan", side_effect=fake_scan), \
                mock.patch.object(agent_plugin.core, "push", side_effect=lambda d, app, f: pushed.append(app)), \
                mock.patch.object(agent_plugin.core, "switch_diy_app", side_effect=lambda d, app: switched.append(app)), \
                mock.patch.object(agent_plugin.core, "delete_app", side_effect=lambda d, app: deleted.append(app)), \
                mock.patch.object(stop, "wait", side_effect=fast_wait):
            agent_plugin.run_loop(
                "192.168.1.9", 1, stop=stop, log=lambda *a: None,
                options={"source": "auto", "auto_dismiss": "1"},
            )

        self.assertGreaterEqual(len(pushed), 10)
        self.assertTrue(all(app == "agent" for app in pushed))
        # Switched to agent on busy, switched to agent on blocked, then back to matrixclock on idle
        self.assertEqual(switched, ["agent", "agent", "matrixclock"])
        self.assertEqual(deleted, ["agent"])

    def test_agent_always_on_mode_pushes_idle(self):
        with mock.patch.object(agent_plugin, "scan", return_value=(0, 0, False, False)), \
                mock.patch.object(agent_plugin.core, "push") as push_m:
            agent_plugin.run_loop(
                "192.168.1.9", 1, once=True, log=lambda *a: None,
                options={"source": "auto", "auto_dismiss": "0"},
            )
            push_m.assert_called_once()
            self.assertEqual(push_m.call_args[0][1], "agent")

    def test_panel_bootstrap_pinned_order(self):
        panel = _load_module("pixbar_panel_test", "pixbar_panel.py")
        events = []

        class _FakeRunner:
            def __init__(self, name):
                self.name = name
                self.interval = 1
                self._running = False
            def push_once(self, device, idx):
                events.append(("push_once", self.name))
            def start(self, device, interval):
                self._running = True
                events.append(("start", self.name))
            def running(self):
                return self._running

        fake_runners = {
            "matrixclock": _FakeRunner("matrixclock"),
            "stock": _FakeRunner("stock"),
            "sysmon": _FakeRunner("sysmon"),
            "agent": _FakeRunner("agent"),
        }
        with mock.patch.object(panel, "RUNNERS", fake_runners), \
                mock.patch.object(panel.core, "switch_diy_app", side_effect=lambda d, a: events.append(("switch", a))), \
                mock.patch.object(panel.time, "sleep"):
            panel.bootstrap_pinned_apps("192.168.1.9")

        self.assertEqual(
            events,
            [
                ("push_once", "matrixclock"),
                ("start", "matrixclock"),
                ("push_once", "stock"),
                ("start", "stock"),
                ("push_once", "sysmon"),
                ("start", "sysmon"),
                ("switch", "matrixclock"),
                ("start", "agent"),
            ],
        )

    def test_multihost_scan_merges_remote_pc_and_nas_and_subagents(self):
        now = 1_700_000_000.0
        remote = {
            "pc": {
                "host": "pc",
                "updatedAt": now - 2,
                "sessions": {"pc-1": {"status": "busy", "updatedAt": now - 2}},
                "subagents": ["sub-pc"],
            },
            "nas": {
                "host": "nas",
                "updatedAt": now - 3,
                "sessions": {
                    "nas-1": {"status": "idle", "updatedAt": now - 3},
                    "sub-pc": {"status": "busy", "updatedAt": now - 1},
                },
                "subagents": [],
            },
        }
        with tempfile.TemporaryDirectory() as tmp:
            brain = Path(tmp) / "brain"
            state_path = Path(tmp) / ".pixdeck_agent_state.json"
            s, subs, busy, blocked = agent_plugin._scan_antigravity(
                now, brain_dir=str(brain), state_path=str(state_path), remote_states=remote
            )
            self.assertEqual((s, subs, busy, blocked), (2, 1, True, False))

            # Once pc goes idle too, combined busy/blocked drops to False
            remote["pc"]["sessions"]["pc-1"]["status"] = "idle"
            remote["nas"]["sessions"]["sub-pc"]["status"] = "idle"
            s, subs, busy, blocked = agent_plugin._scan_antigravity(
                now, brain_dir=str(brain), state_path=str(state_path), remote_states=remote
            )
            self.assertEqual((s, subs, busy, blocked), (2, 0, False, False))

    def test_hook_publishes_mqtt_retained_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            state_path = root / "state.json"
            mqtt_cfg_path = root / "mqtt.json"
            brain = root / "brain"
            sub_meta = brain / "p1" / ".system_generated" / "subagents" / "sub-99.json"
            sub_meta.parent.mkdir(parents=True, exist_ok=True)
            sub_meta.write_text(json.dumps({"conversationId": "sub-99"}), encoding="utf-8")
            mqtt_cfg_path.write_text(
                json.dumps({"host": "192.168.1.233", "port": 28548, "user": "u", "pass": "p", "agent_host": "pc"}),
                encoding="utf-8",
            )

            pub_inst = mock.MagicMock()
            with mock.patch.object(hook.mq, "MqttPublisher", return_value=pub_inst) as pub_cls:
                raw = json.dumps({"hookEventName": "PreInvocation", "conversationId": "c1"}).encode("utf-8")
                resp = hook.handle_hook(
                    raw_bytes=raw,
                    state_path=state_path,
                    mqtt_config_path=mqtt_cfg_path,
                    brain_dir=brain,
                )
            self.assertEqual(resp, "{}")
            pub_cls.assert_called_once()
            pub_inst.publish.assert_called_once()
            topic, body = pub_inst.publish.call_args[0][:2]
            self.assertEqual(topic, "pixdeck/agent/state/pc")
            self.assertTrue(pub_inst.publish.call_args[1]["retain"])
            parsed = json.loads(body)
            self.assertEqual(parsed["host"], "pc")
            self.assertEqual(parsed["sessions"]["c1"]["status"], "busy")
            self.assertEqual(parsed["subagents"], ["sub-99"])
            pub_inst.close.assert_called_once()

    def test_panel_mqtt_discovery_brightness_and_relay_endpoints(self):
        panel = _load_module("pixbar_panel_relay_test", "pixbar_panel.py")
        with tempfile.TemporaryDirectory() as tmp:
            panel.CONFIG_PATH = os.path.join(tmp, ".pixbar.json")
            panel.Handler.device = ""
            panel.Handler.bind_host = "0.0.0.0"
            core.clear_remote_agent_states()

            # 1. MQTT getBase updates device IP dynamically
            with mock.patch.object(panel.core, "_transport", {"mode": "mqtt", "prefix": "ulanzi_2c9d"}):
                panel._handle_mqtt_message("ulanzi_2c9d/getBase", b'{"ip":"192.168.1.188"}', False)
                self.assertEqual(panel.Handler.device, "192.168.1.188")
                self.assertEqual(panel.load_device(), "192.168.1.188")

                # 2. MQTT agent state ingestion
                panel._handle_mqtt_message(
                    "pixdeck/agent/state/nas",
                    b'{"host":"nas","sessions":{"n1":{"status":"blocked","updatedAt":1700000000}}}',
                    True,
                )
                self.assertIn("nas", core.get_remote_agent_states())

                # 3. MQTT brightness topic forwards to discovered IP
                with mock.patch.object(panel.core, "set_brightness") as sb:
                    panel._handle_mqtt_message("pixdeck/clock/brightness", b"mid", False)
                    sb.assert_called_once_with("192.168.1.188", "mid")

            # 4. HTTP relay endpoints
            srv = ThreadingHTTPServer(("127.0.0.1", 0), panel.Handler)
            port = srv.server_address[1]
            t = threading.Thread(target=srv.serve_forever, daemon=True)
            t.start()
            try:
                with mock.patch.object(panel.core, "push") as push_m, \
                        mock.patch.object(panel.core, "switch_diy_app") as sw_m, \
                        mock.patch.object(panel.core, "set_brightness") as sb_m:
                    req1 = urllib.request.Request(
                        f"http://127.0.0.1:{port}/api/relay/custom?name=ring_alert",
                        data=b'{"duration":40}',
                        headers={"Content-Type": "application/json"},
                        method="POST",
                    )
                    with urllib.request.urlopen(req1, timeout=3) as r:
                        self.assertEqual(r.status, 200)
                    push_m.assert_called_once_with("192.168.1.188", "ring_alert", {"duration": 40}, force=True)

                    req2 = urllib.request.Request(
                        f"http://127.0.0.1:{port}/api/relay/switch?name=matrixclock",
                        data=b"",
                        method="POST",
                    )
                    with urllib.request.urlopen(req2, timeout=3) as r:
                        self.assertEqual(r.status, 200)
                    sw_m.assert_called_once_with("192.168.1.188", "matrixclock")

                    req3 = urllib.request.Request(
                        f"http://127.0.0.1:{port}/api/relay/brightness?level=low",
                        data=b"",
                        method="POST",
                    )
                    with urllib.request.urlopen(req3, timeout=3) as r:
                        self.assertEqual(r.status, 200)
                    sb_m.assert_called_once_with("192.168.1.188", "low")
            finally:
                srv.shutdown()
                srv.server_close()
                core.clear_remote_agent_states()

    def test_stock_items_exclude_msft(self):
        self.assertEqual(stock_plugin.ITEMS, ["AAPL", "GOOGL", "NVDA"])
        self.assertNotIn("MSFT", stock_plugin.LOGO_FILES)
        self.assertEqual(set(stock_plugin.LOGO_FILES.keys()), {"AAPL", "GOOGL", "NVDA"})

    def test_sysmon_proc_cpu_and_ram_only(self):
        self.assertEqual(sysmon_plugin.ITEMS, ["CPU", "RAM"])
        self.assertEqual(set(sysmon_plugin.GETTERS.keys()), {"CPU", "RAM"})
        self.assertFalse(hasattr(sysmon_plugin, "get_gpu"))
        self.assertFalse(hasattr(sysmon_plugin, "get_dsk"))

        with tempfile.TemporaryDirectory() as tmp:
            mem_path = Path(tmp) / "meminfo"
            mem_path.write_text(
                "MemTotal:       1000000 kB\nMemFree:         200000 kB\nMemAvailable:    600000 kB\n",
                encoding="utf-8",
            )
            self.assertEqual(sysmon_plugin.get_ram(proc_meminfo=str(mem_path)), 40)

        with mock.patch.object(sysmon_plugin, "_read_proc_stat", side_effect=[(1000, 600), (1100, 675)]), \
                mock.patch.object(sysmon_plugin.time, "sleep"):
            self.assertEqual(sysmon_plugin.get_cpu(proc_stat="/proc/stat", sample_delay=0.01), 25)

    def test_pinned_duration_enforced_in_core_push(self):
        pub_calls = []

        class _FakePub:
            def publish(self, topic, payload, retain=None):
                pub_calls.append((topic, json.loads(payload)))
            def close(self):
                pass

        core._transport.update({"mode": "mqtt", "publisher": _FakePub(), "prefix": "ulanzi_2c9d"})
        core.set_pinned_apps(["matrixclock", "stock", "sysmon"])
        try:
            core.push("192.168.1.9", "stock", {"duration": 7, "text": []})
            core.push("192.168.1.9", "stock", {}, force=True)
            core.push("192.168.1.9", "notice", {"duration": 5, "text": []})
        finally:
            core.set_pinned_apps([])

        self.assertEqual(pub_calls[0], ("ulanzi_2c9d/custom/stock", {"duration": core.PINNED_DURATION, "text": []}))
        self.assertEqual(pub_calls[1], ("ulanzi_2c9d/custom/stock", {}))
        self.assertEqual(pub_calls[2], ("ulanzi_2c9d/custom/notice", {"duration": 5, "text": []}))

    def test_schedule_repin_skips_when_all_pinned_present(self):
        panel = _load_module("pixbar_panel_repin_test", "pixbar_panel.py")
        panel.Handler.device = "192.168.1.9"

        # Case 1: all pinned apps present -> skip bootstrap
        panel._last_repin_at = 0.0
        with mock.patch.object(panel, "device_get", return_value={"apps": ["matrixclock", "stock", "sysmon"]}), \
                mock.patch.object(panel, "bootstrap_pinned_apps") as boot_m, \
                mock.patch.object(panel.time, "sleep"):
            panel._schedule_repin(delay=0)
            time.sleep(0.05)
            boot_m.assert_not_called()

        # Case 2: missing pinned app -> run bootstrap
        panel._last_repin_at = 0.0
        with mock.patch.object(panel, "device_get", return_value={"apps": ["matrixclock"]}), \
                mock.patch.object(panel, "bootstrap_pinned_apps") as boot_m, \
                mock.patch.object(panel.time, "sleep"):
            panel._schedule_repin(delay=0)
            time.sleep(0.05)
            boot_m.assert_called_once_with("192.168.1.9")

    def test_runner_switches_for_temp_app_not_pinned(self):
        panel = _load_module("pixbar_panel_runner_sw_test", "pixbar_panel.py")
        panel.RUNNERS["matrixclock"].active = True
        try:
            temp_r = panel.RUNNERS["notice"]
            pinned_r = panel.RUNNERS["stock"]
            with mock.patch.object(panel.core, "loop_callable", return_value=lambda **kw: kw["stop"].wait(1)), \
                    mock.patch.object(panel, "_switch_later") as sw_later_m:
                pinned_r.start("192.168.1.9", 7)
                sw_later_m.assert_not_called()
                pinned_r.stop_run()

                temp_r.start("192.168.1.9", 5)
                sw_later_m.assert_called_once_with("192.168.1.9", "notice", delay=0.35)

            with mock.patch.object(panel.core, "switch_diy_app") as sw_m, \
                    mock.patch.object(panel.core, "push") as push_m:
                temp_r.stop_run("192.168.1.9")
                sw_m.assert_called_once_with("192.168.1.9", "matrixclock")
                push_m.assert_called_once_with("192.168.1.9", "notice", {}, force=True)
        finally:
            panel.RUNNERS["matrixclock"].active = False

    def test_reconcile_switches_back_only_when_temp_removed(self):
        panel = _load_module("pixbar_panel_reconcile_test", "pixbar_panel.py")
        panel.RUNNERS["matrixclock"].active = True
        panel.RUNNERS["stock"].active = True
        panel.RUNNERS["sysmon"].active = True
        panel.RUNNERS["notice"].active = False
        panel._pushonce_at.pop("notice", None)
        try:
            with mock.patch.object(panel.core, "push") as push_m, \
                    mock.patch.object(panel.core, "switch_diy_app") as sw_m:
                kept = panel.reconcile("192.168.1.9", ["matrixclock", "stock", "sysmon"])
                self.assertEqual(kept, ["matrixclock", "stock", "sysmon"])
                push_m.assert_not_called()
                sw_m.assert_not_called()

            with mock.patch.object(panel.core, "push") as push_m, \
                    mock.patch.object(panel.core, "switch_diy_app") as sw_m:
                kept = panel.reconcile("192.168.1.9", ["matrixclock", "stock", "sysmon", "notice"])
                self.assertEqual(kept, ["matrixclock", "stock", "sysmon"])
                push_m.assert_called_once_with("192.168.1.9", "notice", {}, force=True)
                sw_m.assert_called_once_with("192.168.1.9", "matrixclock")
        finally:
            panel.RUNNERS["matrixclock"].active = False
            panel.RUNNERS["stock"].active = False
            panel.RUNNERS["sysmon"].active = False


if __name__ == "__main__":
    unittest.main()
