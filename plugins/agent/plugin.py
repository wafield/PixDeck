#!/usr/bin/env python3
"""agent — Agent 监控（主信息流插件, 跨平台支持 Antigravity + Claude Code）

显示本机 Antigravity 与 Claude Code 的活动: 几个会话在跑、是否正在执行、是否等待处理、并行子 agent 数。
- Antigravity: 结合 ~/.gemini/antigravity/.pixdeck_agent_state.json (hook 状态) 与
  ~/.gemini/antigravity/brain/*/.system_generated/logs/transcript.jsonl 活跃扫描。
- Claude Code: ~/.claude/projects/*/*.jsonl 中近 ACTIVE 秒内有更新的会话及 <session>/subagents/；
  非 Windows 上用 ps 检测 claude 进程 CPU。
画面: 左侧大数字=会话数(阻塞红/忙绿/闲白); 右侧扫描灯(忙绿扫/阻塞红闪/闲暗点); 底部黄点=子 agent 数。

单独运行: python plugins/agent/plugin.py [--device IP] [--dry-run] [--once]
"""
import glob
import json
import os
import re
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
import pixbar_core as core

APP = "agent"
NAME = "Agent 监控"
GROUP = "信息"
DESC = "显示本机 Antigravity / Claude Code 会话：几个在跑、是否正在执行、是否等待处理、并行子 agent 数。"
DEFAULT_INTERVAL = 1
DEFAULT_CLOCK_APP = "matrixclock"
ITEMS = ["agent"]
OPTIONS = [
    {
        "key": "source",
        "label": "来源",
        "default": "auto",
        "choices": [
            ["auto", "自动(Antigravity+Claude)"],
            ["antigravity", "Antigravity"],
            ["claude", "Claude Code"],
        ],
    },
    {
        "key": "auto_dismiss",
        "label": "空闲自动退出",
        "default": "1",
        "choices": [
            ["1", "是(返回数字雨时钟)"],
            ["0", "否(常驻显示IDLE)"],
        ],
    },
]
_SOURCE = "auto"

PROJ = os.path.expanduser("~/.claude/projects")
AG_BRAIN = os.path.expanduser("~/.gemini/antigravity/brain")
AG_STATE = os.path.expanduser("~/.gemini/antigravity/.pixdeck_agent_state.json")

ACTIVE, SUB = 180, 40               # 活跃会话窗 / 子agent 窗(秒)
BUSY_FILE_WINDOW = 15               # 无 hook 状态时按 transcript 最近修改判忙(秒)
BUSY_STALE = 120                    # hook busy/blocked 超时保护(秒), 防崩溃后一直挂忙
CPU_BUSY = 8.0                      # claude 进程 CPU 超此值视为"正在生成"
TICK = 0.4                          # 推帧/动画节奏
POLL_EVERY = 5                      # 每 5 帧(2s)重新扫描一次状态
SCANX0, SCANX1 = 22, 49            # 扫描灯轨道
GREEN, WHITE, DIM, GRAY, SUBC, RED = "#3EE08A", "#E9EBEE", "#2A3038", "#5B626D", "#FFD000", "#FF5A52"


def _claude_busy():
    """非 Windows 下任一 claude 进程 CPU 超阈值 = 此刻在生成。"""
    if os.name == "nt":
        return False
    try:
        out = subprocess.run(["ps", "-axo", "pcpu,args"], capture_output=True, text=True, timeout=5).stdout
    except Exception:
        return False
    for ln in out.splitlines():
        if re.search(r"\bclaude\b", ln) and "plugins/" not in ln and "grep" not in ln:
            try:
                if float(ln.split()[0]) > CPU_BUSY:
                    return True
            except Exception:
                pass
    return False


def _scan_claude(now, proj_dir=None):
    """扫描 Claude Code 会话, 返回 (sessions, subs, busy, False)。"""
    base = proj_dir if proj_dir is not None else PROJ
    sessions = subs = 0
    for f in glob.glob(os.path.join(base, "*", "*.jsonl")):
        try:
            mtime = os.path.getmtime(f)
        except OSError:
            continue
        if now - mtime > ACTIVE:
            continue
        sessions += 1
        sid = os.path.splitext(os.path.basename(f))[0]
        sub_dir = os.path.join(os.path.dirname(f), sid, "subagents")
        if os.path.isdir(sub_dir):
            for s in glob.glob(os.path.join(sub_dir, "*.jsonl")):
                try:
                    if now - os.path.getmtime(s) < SUB:
                        subs += 1
                except OSError:
                    pass
    busy = _claude_busy() if sessions > 0 else False
    return sessions, subs, busy, False


def _collect_ag_subagents(brain_dir):
    """收集所有已登记的 Antigravity 子 agent conversation ID。"""
    sub_ids = set()
    for p in glob.glob(os.path.join(brain_dir, "*", ".system_generated", "subagents", "*.json")):
        sub_ids.add(os.path.splitext(os.path.basename(p))[0])
        try:
            with open(p, encoding="utf-8", errors="replace") as fh:
                data = json.load(fh)
            if isinstance(data, dict) and data.get("conversationId"):
                sub_ids.add(str(data["conversationId"]))
        except Exception:
            pass
    return sub_ids


def _load_ag_hook_state(state_path, now):
    """读取 hook 状态文件, 过滤过期会话并对长期无心跳的 busy/blocked 降级为 idle。"""
    if not state_path or not os.path.isfile(state_path):
        return {}
    try:
        with open(state_path, encoding="utf-8", errors="replace") as fh:
            data = json.load(fh)
    except Exception:
        return {}
    raw_sessions = data.get("sessions") if isinstance(data, dict) else None
    if not isinstance(raw_sessions, dict):
        return {}
    active = {}
    for cid, entry in raw_sessions.items():
        if not isinstance(entry, dict):
            continue
        try:
            updated_at = float(entry.get("updatedAt", 0) or 0)
        except (TypeError, ValueError):
            continue
        age = now - updated_at
        if age > ACTIVE:
            continue
        status = str(entry.get("status") or "idle")
        if status in ("busy", "blocked") and age > BUSY_STALE:
            status = "idle"
        active[str(cid)] = {"status": status, "updatedAt": updated_at}
    return active


def _scan_antigravity(now, brain_dir=None, state_path=None, remote_states=None):
    """扫描 Antigravity 本机与远程 MQTT 上报的会话状态, 返回 (sessions, subs, busy, blocked)。"""
    bdir = brain_dir if brain_dir is not None else AG_BRAIN
    spath = state_path if state_path is not None else AG_STATE
    rem = core.get_remote_agent_states() if remote_states is None else remote_states

    subagent_ids = _collect_ag_subagents(bdir)
    hook_sessions = _load_ag_hook_state(spath, now)

    for host_payload in (rem or {}).values():
        if not isinstance(host_payload, dict):
            continue
        for sid in host_payload.get("subagents") or []:
            subagent_ids.add(str(sid))
        raw_sessions = host_payload.get("sessions")
        if not isinstance(raw_sessions, dict):
            continue
        for cid, entry in raw_sessions.items():
            if not isinstance(entry, dict):
                continue
            try:
                updated_at = float(entry.get("updatedAt", 0) or 0)
            except (TypeError, ValueError):
                continue
            age = now - updated_at
            if age > ACTIVE:
                continue
            status = str(entry.get("status") or "idle")
            if status in ("busy", "blocked") and age > BUSY_STALE:
                status = "idle"
            prev = hook_sessions.get(str(cid))
            if prev is None or updated_at >= prev["updatedAt"]:
                hook_sessions[str(cid)] = {"status": status, "updatedAt": updated_at}

    hook_parents = {cid: info for cid, info in hook_sessions.items() if cid not in subagent_ids}
    hook_subs = {cid: info for cid, info in hook_sessions.items() if cid in subagent_ids}

    parent_ids = set()
    active_subs = set()
    busy = False
    blocked = False

    for f in glob.glob(os.path.join(bdir, "*", ".system_generated", "logs", "transcript.jsonl")):
        cid = os.path.basename(os.path.dirname(os.path.dirname(os.path.dirname(f))))
        try:
            age = now - os.path.getmtime(f)
        except OSError:
            continue
        if cid in subagent_ids:
            if cid not in hook_subs and age < SUB:
                active_subs.add(cid)
                if age <= BUSY_FILE_WINDOW:
                    busy = True
        elif age <= ACTIVE:
            parent_ids.add(cid)
            if cid not in hook_parents and age <= BUSY_FILE_WINDOW:
                busy = True

    for cid, info in hook_parents.items():
        parent_ids.add(cid)
        if info["status"] == "blocked":
            blocked = True
        elif info["status"] == "busy":
            busy = True

    for cid, info in hook_subs.items():
        if info["status"] == "blocked":
            active_subs.add(cid)
            blocked = True
        elif info["status"] == "busy":
            active_subs.add(cid)
            busy = True

    return len(parent_ids), len(active_subs), busy, blocked


def scan(source=None):
    """返回 (活跃会话数, 子agent数, busy, blocked)。"""
    now = time.time()
    src = source or _SOURCE
    sessions = subs = 0
    busy = blocked = False

    if src in ("auto", "antigravity"):
        s, sub, b, blk = _scan_antigravity(now)
        sessions += s
        subs += sub
        busy = busy or b
        blocked = blocked or blk
    if src in ("auto", "claude"):
        s, sub, b, blk = _scan_claude(now)
        sessions += s
        subs += sub
        busy = busy or b
        blocked = blocked or blk

    return sessions, subs, busy, blocked


def render(sessions, subs, busy, phase, interval, blocked=False):
    """生成 52x16 设备帧字典。"""
    dur = max(int(interval or 1), 15)
    if sessions == 0:
        return {"duration": dur, "text": [
            {"content": "IDLE", "fontHeight": 10, "x": -1000, "y": 3,
             "align": "center", "rect": [0, 0, 52, 16], "color": GRAY}]}
    color = RED if blocked else (GREEN if busy else WHITE)
    text = [{"content": str(sessions), "fontHeight": 10, "x": 3, "y": 3, "color": color}]
    draw = []
    span = SCANX1 - SCANX0
    if blocked:                                    # 等待处理/错误: 红灯脉动告警
        draw.append({"dl": [SCANX0, 8, SCANX1 + 2, 8, DIM]})
        if phase % 2 == 0:
            draw.append({"df": [SCANX0 + 6, 7, 16, 2, RED]})
        else:
            draw.append({"df": [SCANX0 + 11, 7, 6, 2, RED]})
    elif busy:                                     # 扫描灯来回扫
        p = phase % (2 * span)
        x = SCANX0 + (p if p <= span else 2 * span - p)
        draw.append({"df": [x, 7, 3, 2, GREEN]})
        draw.append({"dl": [SCANX0, 8, SCANX1 + 2, 8, DIM]})
    else:                                          # 闲: 轨道上一颗暗点
        draw.append({"dl": [SCANX0, 8, SCANX1 + 2, 8, DIM]})
        draw.append({"df": [(SCANX0 + SCANX1) // 2, 7, 2, 2, GRAY]})
    for k in range(min(subs, 10)):                 # 底部子agent 黄点
        draw.append({"df": [SCANX0 + k * 3, 13, 2, 2, SUBC]})
    return {"duration": dur, "text": text, "draw": draw}


def frame_for(item, interval):
    s, sub, b, blk = scan(_SOURCE)
    return render(s, sub, b, 0, interval, blocked=blk), f"sessions={s} busy={b} blocked={blk} subs={sub}"


def run_loop(device, interval, stop=None, log=print, dry_run=False, once=False, options=None):
    global _SOURCE
    i = 0
    cached = (0, 0, False, False)
    prev_source = None
    showing = False
    was_blocked = False
    while stop is None or not stop.is_set():
        opts = options or {}
        source = opts.get("source", "auto")
        auto_dismiss = str(opts.get("auto_dismiss", "1")) != "0"
        _SOURCE = source
        if i % POLL_EVERY == 0 or source != prev_source:
            cached = scan(source)
            prev_source = source
        s, sub, b, blk = cached

        if auto_dismiss:
            is_active = bool(b or blk)
            if is_active:
                frame = render(s, sub, b, i, interval, blocked=blk)
                if not dry_run:
                    try:
                        core.push(device, APP, frame)
                    except Exception as e:
                        log(f"  push fail: {e}")
                    if not showing or (blk and not was_blocked):
                        try:
                            core.switch_diy_app(device, APP)
                        except Exception as e:
                            log(f"  switch fail: {e}")
                        log(f"{time.strftime('%H:%M:%S')}  active -> {APP} (sessions={s} busy={b} blocked={blk} subs={sub})")
                elif i % POLL_EVERY == 0:
                    log(f"{time.strftime('%H:%M:%S')}  sessions={s} busy={b} blocked={blk} subs={sub}")
                showing = True
                was_blocked = blk
            else:
                if showing:
                    if not dry_run:
                        try:
                            core.switch_diy_app(device, DEFAULT_CLOCK_APP)
                        except Exception as e:
                            log(f"  switch back fail: {e}")
                        try:
                            core.delete_app(device, APP)
                        except Exception as e:
                            log(f"  delete fail: {e}")
                    log(f"{time.strftime('%H:%M:%S')}  idle -> dismissed {APP}, returned to {DEFAULT_CLOCK_APP}")
                    showing = False
                    was_blocked = False
                elif dry_run and (once or i % POLL_EVERY == 0):
                    log(f"{time.strftime('%H:%M:%S')}  sessions={s} busy={b} blocked={blk} subs={sub} (idle/hidden)")
        else:
            frame = render(s, sub, b, i, interval, blocked=blk)
            if not dry_run:
                try:
                    core.push(device, APP, frame)
                except Exception as e:
                    log(f"  push fail: {e}")
            elif i % POLL_EVERY == 0:
                log(f"{time.strftime('%H:%M:%S')}  sessions={s} busy={b} blocked={blk} subs={sub}")
            showing = True

        i += 1
        if once:
            break
        if stop is not None:
            if stop.wait(TICK):
                break
        else:
            time.sleep(TICK)

    if showing and auto_dismiss and not dry_run and device:
        try:
            core.switch_diy_app(device, DEFAULT_CLOCK_APP)
        except Exception:
            pass


if __name__ == "__main__":
    core.standalone(sys.modules[__name__])
