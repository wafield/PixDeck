#!/usr/bin/env python3
"""sysmon — 系统监控 -> 像素时钟 DIY "sysmon"（插件）

监控本机(NAS / Linux 通过 /proc/stat 与 /proc/meminfo 采集 CPU 与内存), 或局域网内另一台装了探针的机器。
两种显示(面板"显示"下拉可实时切换):
  bar   — 全屏轮播 CPU / RAM: 白标签 + 染色数值(右对齐) + 右侧 7x10 负载柱。
  chart — CPU 走势图: 左侧染色数值 + 右侧 draw 折线(最近 ~30 个采样, 每 tick 滚动)。
颜色按负载: <50 绿 / <80 黄 / >=80 红。

单独运行: python3 plugins/sysmon/plugin.py [--device IP] [--interval 5] [--dry-run] [--once]
"""
import os, sys, json, time, urllib.request
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
import pixbar_core as core

APP = "sysmon"
NAME = "系统监控"
GROUP = "信息"
DESC = "系统监控：通过 Linux /proc 监控本机(NAS)的 CPU/内存，柱状图或 CPU 走势图。"
DEFAULT_INTERVAL = 5
ITEMS = ["CPU", "RAM"]
WHITE = "#FFFFFF"
OPTIONS = [
    {"key": "display", "label": "显示", "default": "bar",
     "choices": [["bar", "柱子(轮播 CPU/RAM)"], ["chart", "CPU 走势图"]]},
    {"key": "remote", "label": "远程地址(留空=本机)", "type": "text", "default": ""},
]

_REMOTE = ""                              # 当前远程地址(run_loop 按选项实时更新), 供 frame_for/push_once 复用
_NOSNAP = object()                        # 哨兵: 区分"未传快照(需现拉)" 与 "已拉但失败(None, 勿重拉)"


# ---- 本机采集(Linux /proc) ----
def _read_proc_stat(path):
    with open(path, encoding="utf-8") as f:
        v = list(map(int, f.readline().split()[1:]))
    idle = v[3] + (v[4] if len(v) > 4 else 0)        # idle + iowait
    return sum(v), idle


def get_cpu(proc_stat="/proc/stat", sample_delay=0.25):
    try:
        t1, i1 = _read_proc_stat(proc_stat)
        time.sleep(sample_delay)
        t2, i2 = _read_proc_stat(proc_stat)
        dt, di = t2 - t1, i2 - i1
        return int(round(100 * (dt - di) / dt)) if dt > 0 else None
    except Exception:
        return None


def get_ram(proc_meminfo="/proc/meminfo"):
    try:
        info = {}
        with open(proc_meminfo, encoding="utf-8") as f:
            for line in f:
                k, _, rest = line.partition(":")
                parts = rest.split()
                if parts:
                    info[k] = int(parts[0])
        total = info.get("MemTotal", 0)
        avail = info.get("MemAvailable", info.get("MemFree", 0))
        return int(round(100 * (total - avail) / total)) if total > 0 else None
    except Exception:
        return None


GETTERS = {"CPU": get_cpu, "RAM": get_ram}


# ---- 远程采集(向目标机的 agent.py 拉 JSON) ----
def fetch_remote(remote):
    """remote 形如 "192.168.1.10:9099"(可省端口, 默认 9099)。失败返回 None。"""
    hp = (remote or "").split("://", 1)[-1].strip().rstrip("/")
    if not hp:
        return None
    if ":" not in hp:
        hp += ":9099"
    try:
        with urllib.request.urlopen("http://" + hp + "/", timeout=4) as r:
            d = json.load(r)
        return {"CPU": d.get("cpu"), "RAM": d.get("ram")}
    except Exception:
        return None


def read_value(label, remote, snap=_NOSNAP):
    """取一个指标: remote 非空用远程快照, 否则本机 /proc。snap 缺省(frame_for/push_once)时现拉一次;
    run_loop 已每 tick 拉过一次会把 snap 传进来(即便是 None=失败), 避免对挂掉的探针重复重拉。"""
    if remote:
        if snap is _NOSNAP:
            snap = fetch_remote(remote)
        return snap.get(label) if snap else None
    getter = GETTERS.get(label)
    return getter() if getter else None


# ---- 渲染 ----
def load_color(p):
    return "#00FF66" if p < 50 else "#FFD000" if p < 80 else "#FF3030"


def bar_frame(label, v, interval):
    color = load_color(v)
    bx, by, bw, bh = 43, 3, 7, 10
    fill = int(round(max(0, min(100, v)) / 100 * bh))
    if v > 0 and fill < 1:
        fill = 1
    frame = {
        "duration": interval,
        "text": [
            {"content": label, "fontHeight": 10, "x": 2, "y": 3, "color": WHITE},
            {"content": str(v), "fontHeight": 10, "x": -1000, "y": 3,
             "align": "right", "rect": [0, 0, 41, 16], "color": color},
        ],
        "draw": [
            {"dr": [bx, by, bw, bh, color]},
            {"df": [bx, by + (bh - fill), bw, fill, color]},
        ],
    }
    return frame, f"{label:4} {v:3d}%  {color}"


def frame_for(label, interval):
    """供 push_once / standalone --once: 按当前远程设置(_REMOTE)取该指标。"""
    v = read_value(label, _REMOTE)
    if v is None:
        return None
    return bar_frame(label, v, interval)


# ---- CPU 走势图 ----
CHART_DIV = 21                       # 分隔竖线 x(左侧给 "CPU" 标签留位)
CHART_X0, CHART_X1 = 23, 51          # 折线区横向范围(29 列 = 29 采样)
CHART_N = CHART_X1 - CHART_X0 + 1


def _ymap(v):
    return max(0, min(15, 15 - round(max(0, min(100, v)) / 100 * 15)))


def chart_frame(hist, interval):
    """hist=最近 CPU 采样列表(末尾最新)。左 "CPU" 标签(按负载染色) + 右折线。draw <=32 条。"""
    v = hist[-1]
    color = load_color(v)
    draw = [{"dl": [CHART_DIV, 0, CHART_DIV, 15, "#333333"]}]   # 分隔线
    pts = hist[-CHART_N:]
    n = len(pts)
    if n == 1:
        draw.append({"dp": [CHART_X0, _ymap(pts[0]), color]})
    else:
        for k in range(n - 1):
            draw.append({"dl": [CHART_X0 + k, _ymap(pts[k]),
                                CHART_X0 + k + 1, _ymap(pts[k + 1]), color]})
    frame = {
        "duration": interval,
        "text": [{"content": "CPU", "fontHeight": 10, "x": 1, "y": 3,
                  "color": color, "rect": [0, 0, CHART_DIV, 16]}],
        "draw": draw,
    }
    return frame, f"CPU chart {v:3d}%  (n={n})"


def run_loop(device, interval, stop=None, log=print, dry_run=False, once=False, options=None):
    """display=bar: 轮播 CPU/RAM 柱; display=chart: CPU 走势图滚动。
    remote 非空时改为监控该地址的机器。两个选项都可在面板热切换。"""
    global _REMOTE
    options = options or {}
    i = 0
    hist = []
    while stop is None or not stop.is_set():
        _REMOTE = remote = (options.get("remote") or "").strip()
        snap = fetch_remote(remote) if remote else None      # 远程: 每 tick 拉一次, 多项复用
        where = f"@{remote}" if remote else "本机"
        ts = time.strftime("%H:%M:%S")
        if options.get("display", "bar") == "chart":
            v = read_value("CPU", remote, snap)
            if v is None:
                log(f"  read fail: CPU ({where})")
            else:
                hist.append(v); del hist[:-CHART_N]
                frame, line = chart_frame(hist, interval)
                if dry_run:
                    log(f"{ts}  {line} {where}")
                else:
                    try:
                        core.push(device, APP, frame); log(f"{ts}  {line} {where}")
                    except Exception as e:
                        log(f"  push fail: {e}")
        else:
            label = ITEMS[i % len(ITEMS)]; i += 1
            v = read_value(label, remote, snap)
            if v is None:
                log(f"  read fail: {label} ({where})")
            else:
                frame, line = bar_frame(label, v, interval)
                if dry_run:
                    log(f"{ts}  {line} {where}")
                else:
                    try:
                        core.push(device, APP, frame); log(f"{ts}  {line} {where}")
                    except Exception as e:
                        log(f"  push fail: {e}")
        if once:
            break
        if stop is not None:
            if stop.wait(interval):
                break
        else:
            time.sleep(interval)


if __name__ == "__main__":
    core.standalone(sys.modules[__name__])
