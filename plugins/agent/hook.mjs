#!/usr/bin/env node
/**
 * hook.mjs — Antigravity lifecycle hook entrypoint for Node.js (zero dependencies).
 *
 * Designed for hosts without Python 3 (such as Unraid NAS), reading Antigravity hook JSON
 * from stdin, writing local state atomically, and publishing retained state + subagent IDs
 * to MQTT topic `pixdeck/agent/state/<host_id>` with a short 1.5s socket timeout.
 */

import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const REPO_ROOT = path.resolve(__dirname, "..", "..");

const SESSION_TTL_SECONDS = 900;
const ERROR_TERMINATION_REASONS = new Set([
  "ERROR",
  "MAX_INVOCATIONS",
  "MAX_FORCED_INVOCATIONS",
  "MAX_TOKEN_BUDGET_EXCEEDED",
]);

function mapHookEvent(payload) {
  const event = String(payload?.hookEventName || "");
  if (event === "SessionStart") return "idle";
  if (event === "PreInvocation") return "busy";
  if (event === "PreToolUse") {
    const toolName = String(payload?.toolName || "");
    if (toolName && toolName !== "ask_question") return "busy";
    return "blocked";
  }
  if (event === "PostToolUse") {
    return payload?.error ? "blocked" : "busy";
  }
  if (event === "Stop") {
    const reason = String(payload?.terminationReason || "");
    if (payload?.error || ERROR_TERMINATION_REASONS.has(reason)) return "blocked";
    return "idle";
  }
  return "idle";
}

function hookResponseForEvent(event) {
  if (event === "PreToolUse" || event === "Stop") {
    return '{"decision":"allow"}';
  }
  return "{}";
}

function resolveGeminiBase() {
  const home = process.env.AGY_CLI_HOME || process.env.HOME || os.homedir();
  const candidates = [
    path.join(home, ".gemini"),
    "/mnt/user/appdata/antigravity/gemini",
  ];
  for (const dir of candidates) {
    if (fs.existsSync(dir)) return dir;
  }
  return path.join(home, ".gemini");
}

function loadState(statePath) {
  try {
    if (!fs.existsSync(statePath)) return { sessions: {} };
    const data = JSON.parse(fs.readFileSync(statePath, "utf8"));
    if (!data || typeof data !== "object") return { sessions: {} };
    const sessions = data.sessions && typeof data.sessions === "object" ? data.sessions : {};
    return { sessions };
  } catch {
    return { sessions: {} };
  }
}

function saveState(state, statePath) {
  fs.mkdirSync(path.dirname(statePath), { recursive: true });
  const tmpPath = path.join(
    path.dirname(statePath),
    `.pixdeck_agent_state.${process.pid}.${Date.now()}.tmp`
  );
  fs.writeFileSync(tmpPath, JSON.stringify(state, null, 2), "utf8");
  fs.renameSync(tmpPath, statePath);
}

function collectSubagents(geminiBase) {
  const subIds = new Set();
  const brainRoots = [
    path.join(geminiBase, "antigravity", "brain"),
    path.join(geminiBase, "antigravity-cli", "brain"),
  ];
  for (const brainDir of brainRoots) {
    let entries = [];
    try {
      entries = fs.readdirSync(brainDir, { withFileTypes: true });
    } catch {
      continue;
    }
    for (const ent of entries) {
      if (!ent.isDirectory()) continue;
      const subDir = path.join(brainDir, ent.name, ".system_generated", "subagents");
      let files = [];
      try {
        files = fs.readdirSync(subDir);
      } catch {
        continue;
      }
      for (const f of files) {
        if (!f.endsWith(".json")) continue;
        subIds.add(f.slice(0, -5));
        try {
          const parsed = JSON.parse(fs.readFileSync(path.join(subDir, f), "utf8"));
          if (parsed && typeof parsed === "object" && parsed.conversationId) {
            subIds.add(String(parsed.conversationId));
          }
        } catch {
          // ignore malformed subagent descriptor
        }
      }
    }
  }
  return Array.from(subIds).sort();
}

function loadMqttConfig() {
  const cfgCandidates = [
    "/mnt/user/appdata/pixdeck/.agent_mqtt.json",
    path.join(REPO_ROOT, ".agent_mqtt.json"),
  ];
  let cfg = {};
  for (const p of cfgCandidates) {
    try {
      if (fs.existsSync(p)) {
        const parsed = JSON.parse(fs.readFileSync(p, "utf8"));
        if (parsed && typeof parsed === "object") {
          cfg = parsed;
          break;
        }
      }
    } catch {
      // ignore invalid config
    }
  }
  const host = String(process.env.PIXDECK_MQTT_HOST || cfg.host || "").trim();
  const portRaw = Number(process.env.PIXDECK_MQTT_PORT || cfg.port || 1883);
  const port = Number.isFinite(portRaw) && portRaw > 0 ? portRaw : 1883;
  const user =
    process.env.PIXDECK_MQTT_USER !== undefined
      ? process.env.PIXDECK_MQTT_USER
      : String(cfg.user || "");
  const pass =
    process.env.PIXDECK_MQTT_PASS !== undefined
      ? process.env.PIXDECK_MQTT_PASS
      : String(cfg.pass || "");
  const agentHost =
    String(process.env.PIXDECK_AGENT_HOST || cfg.agent_host || os.hostname()).trim() || "nas";
  return { host, port, user, pass, agentHost };
}

function encodeVarLen(n) {
  const bytes = [];
  let x = n;
  do {
    let b = x & 0x7f;
    x >>= 7;
    if (x > 0) b |= 0x80;
    bytes.push(b);
  } while (x > 0);
  return Buffer.from(bytes);
}

function encodeStr(s) {
  const buf = Buffer.from(String(s), "utf8");
  const len = Buffer.allocUnsafe(2);
  len.writeUInt16BE(buf.length, 0);
  return Buffer.concat([len, buf]);
}

function encodeConnect(clientId, username, password) {
  let flags = 0x02;
  if (username) flags |= 0x80;
  if (password) flags |= 0x40;
  const vh = Buffer.from([0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x04, flags, 0x00, 0x00]);
  const parts = [vh, encodeStr(clientId)];
  if (username) parts.push(encodeStr(username));
  if (password) parts.push(encodeStr(password));
  const body = Buffer.concat(parts);
  return Buffer.concat([Buffer.from([0x10]), encodeVarLen(body.length), body]);
}

function encodePublish(topic, payload, retain = true) {
  const header = 0x30 | (retain ? 1 : 0);
  const body = Buffer.concat([encodeStr(topic), Buffer.from(payload, "utf8")]);
  return Buffer.concat([Buffer.from([header]), encodeVarLen(body.length), body]);
}

function publishMqtt(topic, payloadStr, cfg) {
  return new Promise((resolve) => {
    if (!cfg.host) return resolve();
    let settled = false;
    const finish = (sock) => {
      if (settled) return;
      settled = true;
      try {
        sock?.destroy();
      } catch {
        // ignore
      }
      resolve();
    };
    const sock = net.createConnection({ host: cfg.host, port: cfg.port });
    sock.setTimeout(1500);
    const timer = setTimeout(() => finish(sock), 1500);
    const done = () => {
      clearTimeout(timer);
      finish(sock);
    };

    sock.on("error", done);
    sock.on("timeout", done);
    sock.on("connect", () => {
      const clientId = `pixdeck-${cfg.agentHost}`.slice(0, 23);
      sock.write(encodeConnect(clientId, cfg.user, cfg.pass));
    });
    let sentPublish = false;
    sock.on("data", (chunk) => {
      if (!sentPublish && chunk.length >= 4 && (chunk[0] >> 4) === 2) {
        sentPublish = true;
        sock.write(encodePublish(topic, payloadStr, true), () => {
          sock.end();
          done();
        });
      }
    });
  });
}

async function main() {
  let event = "";
  try {
    const raw = fs.readFileSync(0, "utf8").trim();
    const payload = raw ? JSON.parse(raw) : {};
    if (payload && typeof payload === "object") {
      event = String(payload.hookEventName || "");
      const convId = String(payload.conversationId || "default");
      const status = mapHookEvent(payload);
      const now = Date.now() / 1000;

      const geminiBase = resolveGeminiBase();
      const statePath = path.join(geminiBase, "antigravity", ".pixdeck_agent_state.json");
      const state = loadState(statePath);
      const sessions = {};
      for (const [cid, entry] of Object.entries(state.sessions || {})) {
        if (!entry || typeof entry !== "object") continue;
        const updatedAt = Number(entry.updatedAt || 0);
        if (Number.isFinite(updatedAt) && now - updatedAt < SESSION_TTL_SECONDS) {
          sessions[cid] = entry;
        }
      }
      sessions[convId] = { status, event, updatedAt: now };
      saveState({ sessions }, statePath);

      const mqttCfg = loadMqttConfig();
      if (mqttCfg.host) {
        const subagents = collectSubagents(geminiBase);
        const body = JSON.stringify({
          host: mqttCfg.agentHost,
          updatedAt: now,
          sessions,
          subagents,
        });
        await publishMqtt(`pixdeck/agent/state/${mqttCfg.agentHost}`, body, mqttCfg);
      }
    }
  } catch {
    // never block Antigravity lifecycle hooks
  }
  process.stdout.write(hookResponseForEvent(event) + "\n");
}

await main();
