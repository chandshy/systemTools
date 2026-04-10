#!/usr/bin/env python3
"""
System Monitor — Web Dashboard with SSE streaming.

Serves a tablet-friendly NOC dashboard that streams sensor data in real-time
via Server-Sent Events. Reuses sensor gathering from system_monitor.py.

Usage:
    python3 system_monitor_web.py [--port PORT] [--interval SECS] [--bind ADDR]
"""

import argparse
import json
import os
import threading
import time
from http.server import HTTPServer, BaseHTTPRequestHandler
from typing import Any
from urllib.parse import urlparse, parse_qs

import psycopg2
import psycopg2.extras

from system_monitor import (
    gather_all,
    gather_gpu_extra,
    compute_overall_ratio,
    SensorReading,
)


# ---------------------------------------------------------------------------
# Sensor snapshot — polled in background thread, consumed by SSE clients
# ---------------------------------------------------------------------------

class SensorState:
    def __init__(self, interval: float):
        self.interval = interval
        self._lock = threading.Lock()
        self._snapshot: dict[str, Any] = {}
        self._clients: list[threading.Event] = []
        self._running = True

    def start(self):
        t = threading.Thread(target=self._poll_loop, daemon=True)
        t.start()

    def stop(self):
        self._running = False

    def _poll_loop(self):
        while self._running:
            readings = gather_all()
            gpu_info = gather_gpu_extra()
            overall = compute_overall_ratio(readings)

            grouped: dict[str, list[dict]] = {}
            for r in readings:
                grouped.setdefault(r.group, []).append({
                    "label": r.label,
                    "temp": r.temp,
                    "status": r.profile.status(r.temp),
                    "ratio": round(r.profile.ratio(r.temp), 4),
                    "warn": r.profile.warn,
                    "high": r.profile.high,
                    "critical": r.profile.critical,
                    "shutdown": r.profile.shutdown,
                })

            worst = max(readings, key=lambda r: r.profile.ratio(r.temp)) if readings else None

            snapshot = {
                "ts": time.time(),
                "overall_ratio": round(overall, 4),
                "worst_label": worst.label if worst else "",
                "worst_temp": worst.temp if worst else 0,
                "worst_status": worst.profile.status(worst.temp) if worst else "OK",
                "avg_temp": round(sum(r.temp for r in readings) / len(readings), 1) if readings else 0,
                "groups": grouped,
                "gpu": {
                    "power_draw": round(gpu_info.get("power_draw", 0), 1),
                    "power_limit": round(gpu_info.get("power_limit", 0), 1),
                    "mem_used": round(gpu_info.get("mem_used", 0), 2),
                    "mem_total": round(gpu_info.get("mem_total", 0), 2),
                    "fan_speed": gpu_info.get("fan_speed", 0),
                    "gpu_util": gpu_info.get("gpu_util", 0),
                    "mem_util": gpu_info.get("mem_util", 0),
                },
            }

            with self._lock:
                self._snapshot = snapshot
                for ev in self._clients:
                    ev.set()

            time.sleep(self.interval)

    def get_snapshot(self) -> dict:
        with self._lock:
            return self._snapshot.copy()

    def subscribe(self) -> threading.Event:
        ev = threading.Event()
        with self._lock:
            self._clients.append(ev)
        return ev

    def unsubscribe(self, ev: threading.Event):
        with self._lock:
            try:
                self._clients.remove(ev)
            except ValueError:
                pass


# ---------------------------------------------------------------------------
# Database queries for historical data
# ---------------------------------------------------------------------------

DB_CONFIG = {
    "host": os.environ.get("SYSMON_DB_HOST", "localhost"),
    "port": int(os.environ.get("SYSMON_DB_PORT", "5432")),
    "user": os.environ.get("SYSMON_DB_USER", "sysmon"),
    "password": os.environ.get("SYSMON_DB_PASSWORD", ""),
    "dbname": os.environ.get("SYSMON_DB_NAME", "sysmon"),
}


def db_connect():
    return psycopg2.connect(**DB_CONFIG)


def query_history(sensor: str = None, hours: float = 1.0, downsample: int = 300) -> list[dict]:
    """Query sensor readings, downsampled to ~downsample points via time bucketing."""
    conn = db_connect()
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    bucket_secs = max(1, int(hours * 3600 / downsample))

    if sensor:
        cur.execute("""
            SELECT
                date_trunc('second', to_timestamp(
                    floor(extract(epoch FROM ts) / %s) * %s
                )) AS bucket,
                sensor, grp,
                round(avg(temp)::numeric, 1) AS temp,
                round(avg(ratio)::numeric, 4) AS ratio,
                max(status) AS status,
                min(warn_t) AS warn, min(high_t) AS high,
                min(critical_t) AS critical, min(shutdown_t) AS shutdown
            FROM sysmon.readings
            WHERE ts > now() - make_interval(secs => %s)
              AND sensor = %s
            GROUP BY bucket, sensor, grp
            ORDER BY bucket
        """, (bucket_secs, bucket_secs, hours * 3600, sensor))
    else:
        cur.execute("""
            SELECT
                date_trunc('second', to_timestamp(
                    floor(extract(epoch FROM ts) / %s) * %s
                )) AS bucket,
                sensor, grp,
                round(avg(temp)::numeric, 1) AS temp,
                round(avg(ratio)::numeric, 4) AS ratio,
                max(status) AS status,
                min(warn_t) AS warn, min(high_t) AS high,
                min(critical_t) AS critical, min(shutdown_t) AS shutdown
            FROM sysmon.readings
            WHERE ts > now() - make_interval(secs => %s)
            GROUP BY bucket, sensor, grp
            ORDER BY bucket
        """, (bucket_secs, bucket_secs, hours * 3600))

    rows = cur.fetchall()
    conn.close()
    for r in rows:
        r["bucket"] = r["bucket"].isoformat()
        r["temp"] = float(r["temp"])
        r["ratio"] = float(r["ratio"])
        r["warn"] = float(r["warn"])
        r["high"] = float(r["high"])
        r["critical"] = float(r["critical"])
        r["shutdown"] = float(r["shutdown"])
    return rows


def query_system_history(hours: float = 24.0, downsample: int = 500) -> list[dict]:
    """Query system-level snapshots for trend overview."""
    conn = db_connect()
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    bucket_secs = max(1, int(hours * 3600 / downsample))
    cur.execute("""
        SELECT
            date_trunc('second', to_timestamp(
                floor(extract(epoch FROM ts) / %s) * %s
            )) AS bucket,
            round(avg(overall_ratio)::numeric, 4) AS overall_ratio,
            round(avg(avg_temp)::numeric, 1) AS avg_temp,
            round(max(worst_temp)::numeric, 1) AS worst_temp,
            max(worst_status) AS worst_status
        FROM sysmon.system_snapshots
        WHERE ts > now() - make_interval(secs => %s)
        GROUP BY bucket
        ORDER BY bucket
    """, (bucket_secs, bucket_secs, hours * 3600))
    rows = cur.fetchall()
    conn.close()
    for r in rows:
        r["bucket"] = r["bucket"].isoformat()
        r["overall_ratio"] = float(r["overall_ratio"])
        r["avg_temp"] = float(r["avg_temp"])
        r["worst_temp"] = float(r["worst_temp"])
    return rows


def query_sensors_list() -> list[str]:
    """Get distinct sensor names."""
    conn = db_connect()
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT sensor FROM sysmon.readings ORDER BY sensor")
    names = [r[0] for r in cur.fetchall()]
    conn.close()
    return names


# ---------------------------------------------------------------------------
# HTTP handler
# ---------------------------------------------------------------------------

DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, user-scalable=no">
<title>System Monitor — NOC</title>
<style>
  :root {
    --bg: #0d0d1a;
    --panel-bg: #161628;
    --border: #252545;
    --text: #d0d0e0;
    --dim: #555570;
    --accent: #00d4ff;
    --ok: #33cc33;
    --warn: #e6e619;
    --hot: #ff9900;
    --crit: #ff2626;
    --shut: #cc0000;
  }
  * { margin: 0; padding: 0; box-sizing: border-box; }
  html, body { height: 100%; overflow: hidden; }
  body {
    background: var(--bg);
    color: var(--text);
    font-family: 'JetBrains Mono', 'Fira Code', 'Consolas', monospace;
    font-size: 13px;
    display: flex;
    flex-direction: column;
  }

  /* Banner */
  .banner {
    display: flex;
    align-items: center;
    gap: 16px;
    padding: 10px 16px;
    border-bottom: 1px solid var(--border);
    flex-shrink: 0;
  }
  .orb-wrap { position: relative; width: 64px; height: 64px; flex-shrink: 0; }
  .orb {
    width: 64px; height: 64px; border-radius: 50%;
    background: radial-gradient(circle at 35% 35%, #44ff44, #116611);
    box-shadow: 0 0 20px rgba(0,255,0,0.3);
    transition: background 0.8s, box-shadow 0.8s;
  }
  .orb-ring {
    position: absolute; top: 0; left: 0; width: 64px; height: 64px;
  }
  .banner-info { flex: 1; }
  .banner-title { font-size: 20px; font-weight: bold; color: var(--accent); }
  .banner-stats { font-size: 14px; margin-top: 2px; }
  .banner-status { font-size: 18px; font-weight: bold; margin-top: 2px; }
  .legend { display: flex; gap: 12px; align-items: center; flex-shrink: 0; }
  .legend span { font-size: 11px; }
  .dot { display: inline-block; width: 8px; height: 8px; border-radius: 50%; margin-right: 3px; }
  .connection-status {
    font-size: 10px; padding: 3px 8px; border-radius: 10px;
    background: #1a3a1a; color: var(--ok); flex-shrink: 0;
  }
  .connection-status.disconnected { background: #3a1a1a; color: var(--crit); }

  /* Grid */
  .grid {
    display: grid;
    grid-template-columns: 1fr 1fr;
    grid-template-rows: 1fr 1fr;
    gap: 8px;
    padding: 8px;
    flex: 1;
    min-height: 0;
  }
  .panel {
    background: var(--panel-bg);
    border: 1px solid var(--border);
    border-radius: 6px;
    padding: 8px 10px;
    display: flex;
    flex-direction: column;
    overflow-y: auto;
    min-height: 0;
  }
  .panel-title {
    font-size: 13px; font-weight: bold; color: var(--accent);
    margin-bottom: 6px; flex-shrink: 0;
  }
  .panel-body { flex: 1; overflow-y: auto; min-height: 0; }

  /* Sensor rows */
  .sensor { margin-bottom: 3px; }
  .sensor-header {
    display: flex; align-items: center; gap: 6px;
    font-size: 12px; line-height: 1.4;
  }
  .sensor-header.compact { font-size: 11px; line-height: 1.2; }
  .sensor-name { flex: 0 0 120px; color: var(--text); white-space: nowrap;
    overflow: hidden; text-overflow: ellipsis; }
  .sensor-header:not(.compact) .sensor-name { flex: 0 0 160px; }
  .sensor-temp { flex: 0 0 55px; text-align: right; font-weight: bold; }
  .sensor-status { flex: 0 0 50px; text-align: center; font-weight: bold; font-size: 10px; }
  .sensor-thresh { flex: 1; text-align: right; color: var(--dim); font-size: 10px; }

  /* Histogram canvas */
  .hist-canvas {
    width: 100%; height: 20px; display: block; border-radius: 3px;
    background: rgba(15,15,30,0.6);
  }
  .compact .hist-canvas { height: 14px; }

  /* GPU details */
  .gpu-details {
    display: grid; grid-template-columns: repeat(3, 1fr);
    gap: 2px 12px; margin-top: 6px; padding-top: 6px;
    border-top: 1px solid var(--border); font-size: 11px;
  }
  .gpu-field-name { color: var(--dim); }
  .gpu-field-val { font-weight: bold; }

  /* Bottom panels stack two groups */
  .panel-stack { display: flex; flex-direction: column; gap: 8px; }
  .panel-stack .sub-group { flex-shrink: 0; }
  .panel-stack .sub-group:last-child { flex: 1; }
  .sub-group-title {
    font-size: 12px; font-weight: bold; color: var(--accent);
    margin-bottom: 4px; padding-bottom: 3px;
    border-bottom: 1px solid var(--border);
  }
</style>
</head>
<body>

<div class="banner">
  <div class="orb-wrap">
    <div class="orb" id="orb"></div>
    <svg class="orb-ring" viewBox="0 0 64 64">
      <circle cx="32" cy="32" r="29" fill="none" stroke="rgba(255,255,255,0.15)" stroke-width="3"/>
      <circle id="orb-arc" cx="32" cy="32" r="29" fill="none" stroke="rgba(255,255,255,0.4)"
        stroke-width="3" stroke-dasharray="0 182" stroke-linecap="round"
        transform="rotate(-90 32 32)"/>
    </svg>
  </div>
  <div class="banner-info">
    <div class="banner-title">System Health</div>
    <div class="banner-stats" id="banner-stats">—</div>
    <div class="banner-status" id="banner-status">—</div>
  </div>
  <div class="legend">
    <span><span class="dot" style="background:var(--ok)"></span>OK</span>
    <span><span class="dot" style="background:var(--warn)"></span>WARM</span>
    <span><span class="dot" style="background:var(--hot)"></span>HOT</span>
    <span><span class="dot" style="background:var(--crit)"></span>CRIT</span>
    <span><span class="dot" style="background:var(--shut)"></span>SHUT</span>
  </div>
  <a href="/trends" style="font-size:11px; color:var(--accent); text-decoration:none;
    padding:3px 10px; border:1px solid var(--accent); border-radius:10px; flex-shrink:0;">TRENDS</a>
  <div class="connection-status" id="conn-status">CONNECTED</div>
</div>

<div class="grid">
  <div class="panel" id="panel-cores-l">
    <div class="panel-title">CPU Cores — P-cores</div>
    <div class="panel-body" id="cores-l-body"></div>
  </div>
  <div class="panel" id="panel-cores-r">
    <div class="panel-title">CPU Cores — E-cores</div>
    <div class="panel-body" id="cores-r-body"></div>
  </div>
  <div class="panel" id="panel-bl">
    <div class="panel-body panel-stack" id="bl-body"></div>
  </div>
  <div class="panel" id="panel-br">
    <div class="panel-body panel-stack" id="br-body"></div>
  </div>
</div>

<script>
const HIST_MAX = 300;  // 10 min at 2s
const history = {};    // label -> [temps]

function tempColor(ratio) {
  ratio = Math.max(0, Math.min(1, ratio));
  if (ratio < 0.5) { const t = ratio * 2; return [t, 1, 0]; }
  else { const t = (ratio - 0.5) * 2; return [1, 1 - t, 0]; }
}
function statusColor(st) {
  return { OK: '#33cc33', WARM: '#e6e619', HOT: '#ff9900',
           CRITICAL: '#ff2626', SHUTDOWN: '#cc0000' }[st] || '#888';
}
function rgb(c) { return `rgb(${(c[0]*255)|0},${(c[1]*255)|0},${(c[2]*255)|0})`; }

function drawHistogram(canvas, temps, shutdownThresh) {
  const ctx = canvas.getContext('2d');
  const w = canvas.width, h = canvas.height;
  ctx.clearRect(0, 0, w, h);

  const n = temps.length;
  if (!n) return;
  const barW = Math.max(1, w / HIST_MAX);
  const xOff = w - n * barW;

  for (let i = 0; i < n; i++) {
    const ratio = Math.max(0, Math.min(1, temps[i] / shutdownThresh));
    const barH = Math.max(1, ratio * h);
    const c = tempColor(ratio);
    ctx.fillStyle = `rgba(${(c[0]*255)|0},${(c[1]*255)|0},${(c[2]*255)|0},0.85)`;
    ctx.fillRect(xOff + i * barW, h - barH, barW - 0.3, barH);
  }

  // Threshold lines would need warn/high/crit — draw from first sample's profile
}

function drawThresholdLines(canvas, sensor) {
  const ctx = canvas.getContext('2d');
  const w = canvas.width, h = canvas.height;
  for (const [thresh, alpha] of [[sensor.warn, 0.15], [sensor.high, 0.25], [sensor.critical, 0.35]]) {
    const y = h - (thresh / sensor.shutdown) * h;
    if (y > 0 && y < h) {
      ctx.strokeStyle = `rgba(255,255,100,${alpha})`;
      ctx.lineWidth = 0.5;
      ctx.beginPath(); ctx.moveTo(0, y); ctx.lineTo(w, y); ctx.stroke();
    }
  }
}

// Build sensor DOM
function buildSensor(container, s, compact) {
  const id = `sensor-${s.label.replace(/[^a-zA-Z0-9]/g, '_')}`;
  let el = document.getElementById(id);
  if (el) return el;

  el = document.createElement('div');
  el.className = 'sensor' + (compact ? ' compact' : '');
  el.id = id;

  const hdr = document.createElement('div');
  hdr.className = 'sensor-header' + (compact ? ' compact' : '');

  const name = document.createElement('span');
  name.className = 'sensor-name';
  name.textContent = s.label;

  const temp = document.createElement('span');
  temp.className = 'sensor-temp';
  temp.dataset.field = 'temp';

  const status = document.createElement('span');
  status.className = 'sensor-status';
  status.dataset.field = 'status';

  hdr.appendChild(name);
  hdr.appendChild(temp);
  hdr.appendChild(status);

  if (!compact) {
    const thresh = document.createElement('span');
    thresh.className = 'sensor-thresh';
    thresh.textContent = `W:${s.warn} H:${s.high} C:${s.critical} S:${s.shutdown}`;
    hdr.appendChild(thresh);
  }

  const canvas = document.createElement('canvas');
  canvas.className = 'hist-canvas';
  canvas.dataset.field = 'canvas';

  el.appendChild(hdr);
  el.appendChild(canvas);
  container.appendChild(el);

  // Size canvas to actual pixel dimensions
  const resizeCanvas = () => {
    const rect = canvas.getBoundingClientRect();
    canvas.width = rect.width * (window.devicePixelRatio || 1);
    canvas.height = rect.height * (window.devicePixelRatio || 1);
  };
  requestAnimationFrame(resizeCanvas);
  return el;
}

function updateSensor(el, s) {
  // Update history
  if (!history[s.label]) history[s.label] = [];
  const h = history[s.label];
  h.push(s.temp);
  if (h.length > HIST_MAX) h.shift();

  const tempEl = el.querySelector('[data-field="temp"]');
  const statusEl = el.querySelector('[data-field="status"]');
  const canvas = el.querySelector('[data-field="canvas"]');

  const c = tempColor(s.ratio);
  tempEl.textContent = s.temp.toFixed(1) + '°C';
  tempEl.style.color = rgb(c);

  statusEl.textContent = s.status;
  statusEl.style.color = statusColor(s.status);

  // Resize canvas if needed
  const rect = canvas.getBoundingClientRect();
  const dpr = window.devicePixelRatio || 1;
  const cw = (rect.width * dpr) | 0;
  const ch = (rect.height * dpr) | 0;
  if (canvas.width !== cw || canvas.height !== ch) {
    canvas.width = cw;
    canvas.height = ch;
  }

  drawHistogram(canvas, h, s.shutdown);
  drawThresholdLines(canvas, s);
}

// Panel builders — called once, then updated
let panelsBuilt = false;

function buildPanels(data) {
  const coresAll = data.groups.cpu_cores || [];
  const mid = Math.ceil(coresAll.length / 2);
  const coresL = coresAll.slice(0, mid);
  const coresR = coresAll.slice(mid);

  const lBody = document.getElementById('cores-l-body');
  const rBody = document.getElementById('cores-r-body');
  coresL.forEach(s => buildSensor(lBody, s, true));
  coresR.forEach(s => buildSensor(rBody, s, true));

  // Bottom-left: GPU + NVMe
  const blBody = document.getElementById('bl-body');
  const gpuSensors = data.groups.gpu || [];
  const nvmeSensors = data.groups.nvme || [];

  if (gpuSensors.length) {
    const div = document.createElement('div');
    div.className = 'sub-group';
    div.innerHTML = '<div class="sub-group-title">GPU — NVIDIA RTX 4090</div>';
    const wrap = document.createElement('div');
    wrap.id = 'gpu-sensors';
    gpuSensors.forEach(s => buildSensor(wrap, s, false));
    div.appendChild(wrap);

    const details = document.createElement('div');
    details.className = 'gpu-details';
    details.id = 'gpu-details';
    for (const f of ['Power', 'VRAM', 'Fan', 'GPU Util', 'Mem Util']) {
      const cell = document.createElement('div');
      cell.innerHTML = `<span class="gpu-field-name">${f}</span> <span class="gpu-field-val" id="gpu-${f.toLowerCase().replace(' ', '_')}">—</span>`;
      details.appendChild(cell);
    }
    div.appendChild(details);
    blBody.appendChild(div);
  }

  if (nvmeSensors.length) {
    const div = document.createElement('div');
    div.className = 'sub-group';
    div.innerHTML = '<div class="sub-group-title">NVMe — WD_BLACK SN850X (×4)</div>';
    const wrap = document.createElement('div');
    wrap.id = 'nvme-sensors';
    nvmeSensors.forEach(s => buildSensor(wrap, s, false));
    div.appendChild(wrap);
    blBody.appendChild(div);
  }

  // Bottom-right: CPU Package + Board
  const brBody = document.getElementById('br-body');
  const cpuSensors = data.groups.cpu || [];
  const boardSensors = data.groups.board || [];

  if (cpuSensors.length) {
    const div = document.createElement('div');
    div.className = 'sub-group';
    div.innerHTML = '<div class="sub-group-title">CPU Package — i9-14900K</div>';
    const wrap = document.createElement('div');
    wrap.id = 'cpu-sensors';
    cpuSensors.forEach(s => buildSensor(wrap, s, false));
    div.appendChild(wrap);
    brBody.appendChild(div);
  }

  if (boardSensors.length) {
    const div = document.createElement('div');
    div.className = 'sub-group';
    div.innerHTML = '<div class="sub-group-title">Motherboard / PCH / VRM</div>';
    const wrap = document.createElement('div');
    wrap.id = 'board-sensors';
    boardSensors.forEach(s => buildSensor(wrap, s, false));
    div.appendChild(wrap);
    brBody.appendChild(div);
  }

  panelsBuilt = true;
}

function updateAll(data) {
  if (!panelsBuilt) buildPanels(data);

  // Update all sensors
  for (const [group, sensors] of Object.entries(data.groups)) {
    const compact = group === 'cpu_cores';
    for (const s of sensors) {
      const id = `sensor-${s.label.replace(/[^a-zA-Z0-9]/g, '_')}`;
      const el = document.getElementById(id);
      if (el) updateSensor(el, s);
    }
  }

  // Banner
  const ratio = data.overall_ratio;
  const c = tempColor(ratio);
  const orb = document.getElementById('orb');
  const sc = statusColor(data.worst_status);
  orb.style.background = `radial-gradient(circle at 35% 35%, ${rgb([
    Math.min(1, c[0]+0.3), Math.min(1, c[1]+0.3), Math.min(1, c[2]+0.3)
  ])}, ${rgb([c[0]*0.5, c[1]*0.5, 0])})`;
  orb.style.boxShadow = `0 0 24px ${rgb(c)}40`;

  const arc = document.getElementById('orb-arc');
  const circ = 2 * Math.PI * 29;
  arc.setAttribute('stroke-dasharray', `${ratio * circ} ${circ}`);

  document.getElementById('banner-stats').innerHTML =
    `Avg: ${data.avg_temp}°C &nbsp;|&nbsp; Worst: ${data.worst_label} @ ${data.worst_temp.toFixed(1)}°C`;
  document.getElementById('banner-stats').style.color = rgb(c);

  const statusEl = document.getElementById('banner-status');
  statusEl.textContent = data.worst_status;
  statusEl.style.color = sc;

  // GPU details
  const gpu = data.gpu;
  const pEl = document.getElementById('gpu-power');
  if (pEl) {
    const pr = gpu.power_limit > 0 ? gpu.power_draw / gpu.power_limit : 0;
    pEl.textContent = `${gpu.power_draw}W / ${gpu.power_limit}W`;
    pEl.style.color = pr < 0.7 ? 'var(--ok)' : pr < 0.9 ? 'var(--warn)' : 'var(--crit)';
  }
  const vEl = document.getElementById('gpu-vram');
  if (vEl) {
    const vr = gpu.mem_total > 0 ? gpu.mem_used / gpu.mem_total : 0;
    vEl.textContent = `${gpu.mem_used.toFixed(1)} / ${gpu.mem_total.toFixed(1)} GB`;
    vEl.style.color = vr < 0.7 ? 'var(--ok)' : vr < 0.9 ? 'var(--warn)' : 'var(--crit)';
  }
  const fEl = document.getElementById('gpu-fan');
  if (fEl) { fEl.textContent = gpu.fan_speed + '%'; fEl.style.color = 'var(--dim)'; }
  const guEl = document.getElementById('gpu-gpu_util');
  if (guEl) {
    guEl.textContent = gpu.gpu_util + '%';
    guEl.style.color = gpu.gpu_util < 70 ? 'var(--ok)' : gpu.gpu_util < 90 ? 'var(--warn)' : 'var(--crit)';
  }
  const muEl = document.getElementById('gpu-mem_util');
  if (muEl) {
    muEl.textContent = gpu.mem_util + '%';
    muEl.style.color = gpu.mem_util < 70 ? 'var(--ok)' : gpu.mem_util < 90 ? 'var(--warn)' : 'var(--crit)';
  }
}

// SSE connection with auto-reconnect
function connect() {
  const connEl = document.getElementById('conn-status');
  const es = new EventSource('/stream');

  es.onopen = () => {
    connEl.textContent = 'CONNECTED';
    connEl.className = 'connection-status';
  };
  es.onmessage = (ev) => {
    try { updateAll(JSON.parse(ev.data)); }
    catch(e) { console.error('Parse error:', e); }
  };
  es.onerror = () => {
    connEl.textContent = 'DISCONNECTED';
    connEl.className = 'connection-status disconnected';
    es.close();
    setTimeout(connect, 2000);
  };
}

connect();
</script>
</body>
</html>
"""


TRENDS_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>System Monitor — Trends</title>
<style>
  :root {
    --bg: #0d0d1a; --panel-bg: #161628; --border: #252545;
    --text: #d0d0e0; --dim: #555570; --accent: #00d4ff;
    --ok: #33cc33; --warn: #e6e619; --hot: #ff9900; --crit: #ff2626;
  }
  * { margin: 0; padding: 0; box-sizing: border-box; }
  body {
    background: var(--bg); color: var(--text);
    font-family: 'JetBrains Mono', 'Fira Code', monospace;
    font-size: 13px; padding: 12px;
  }
  .top-bar {
    display: flex; align-items: center; gap: 16px;
    margin-bottom: 12px; flex-wrap: wrap;
  }
  .top-bar a {
    color: var(--accent); text-decoration: none; font-size: 11px;
    padding: 3px 10px; border: 1px solid var(--accent); border-radius: 10px;
  }
  h1 { font-size: 20px; color: var(--accent); }
  .controls { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
  .controls select, .controls button {
    background: var(--panel-bg); color: var(--text); border: 1px solid var(--border);
    padding: 4px 10px; border-radius: 4px; font-size: 12px; cursor: pointer;
  }
  .controls button.active { border-color: var(--accent); color: var(--accent); }
  .chart-grid {
    display: grid; grid-template-columns: 1fr 1fr;
    gap: 12px; margin-top: 12px;
  }
  .chart-panel {
    background: var(--panel-bg); border: 1px solid var(--border);
    border-radius: 6px; padding: 10px;
  }
  .chart-panel h2 { font-size: 13px; color: var(--accent); margin-bottom: 6px; }
  .chart-canvas { width: 100%; height: 200px; display: block; }
  .stats-row {
    display: flex; gap: 16px; font-size: 11px; color: var(--dim);
    margin-top: 4px;
  }
  .stats-row span { white-space: nowrap; }
  .stats-row .val { color: var(--text); font-weight: bold; }
  @media (max-width: 900px) { .chart-grid { grid-template-columns: 1fr; } }
</style>
</head>
<body>
<div class="top-bar">
  <a href="/">LIVE</a>
  <h1>Thermal Trends</h1>
  <div class="controls">
    <button onclick="setRange(1)" id="btn-1">1h</button>
    <button onclick="setRange(6)" id="btn-6">6h</button>
    <button onclick="setRange(24)" id="btn-24" class="active">24h</button>
    <button onclick="setRange(72)" id="btn-72">3d</button>
    <button onclick="setRange(168)" id="btn-168">7d</button>
    <button onclick="setRange(720)" id="btn-720">30d</button>
  </div>
</div>

<div class="chart-panel" style="margin-bottom:12px">
  <h2>System Overview</h2>
  <canvas class="chart-canvas" id="chart-system" height="200"></canvas>
  <div class="stats-row" id="stats-system"></div>
</div>

<div class="chart-grid" id="sensor-charts"></div>

<script>
let currentHours = 24;
const sensorColors = {};
const palette = ['#00d4ff','#ff6b6b','#ffd93d','#6bcb77','#4d96ff',
  '#ff922b','#cc5de8','#20c997','#ff6b81','#a9e34b'];
let colorIdx = 0;

function getColor(name) {
  if (!sensorColors[name]) sensorColors[name] = palette[colorIdx++ % palette.length];
  return sensorColors[name];
}

function setRange(h) {
  currentHours = h;
  document.querySelectorAll('.controls button').forEach(b => b.classList.remove('active'));
  document.getElementById('btn-' + h).classList.add('active');
  loadAll();
}

function drawLineChart(canvas, series, opts = {}) {
  // series: [{label, data: [{x: Date, y: number}], color}]
  const ctx = canvas.getContext('2d');
  const dpr = window.devicePixelRatio || 1;
  const rect = canvas.getBoundingClientRect();
  canvas.width = rect.width * dpr;
  canvas.height = rect.height * dpr;
  ctx.scale(dpr, dpr);
  const w = rect.width, h = rect.height;
  const pad = {top: 8, right: 12, bottom: 24, left: 42};
  const cw = w - pad.left - pad.right;
  const ch = h - pad.top - pad.bottom;

  ctx.clearRect(0, 0, w, h);

  // Find data bounds
  let xMin = Infinity, xMax = -Infinity, yMin = Infinity, yMax = -Infinity;
  for (const s of series) {
    for (const p of s.data) {
      if (p.x < xMin) xMin = p.x;
      if (p.x > xMax) xMax = p.x;
      if (p.y < yMin) yMin = p.y;
      if (p.y > yMax) yMax = p.y;
    }
  }
  if (xMin === xMax) xMax = xMin + 1;
  const yPad = (yMax - yMin) * 0.1 || 5;
  yMin = Math.max(0, yMin - yPad);
  yMax = yMax + yPad;

  // Threshold lines
  if (opts.thresholds) {
    for (const [val, color, label] of opts.thresholds) {
      if (val >= yMin && val <= yMax) {
        const y = pad.top + ch - ((val - yMin) / (yMax - yMin)) * ch;
        ctx.strokeStyle = color;
        ctx.lineWidth = 0.5;
        ctx.setLineDash([4, 4]);
        ctx.beginPath(); ctx.moveTo(pad.left, y); ctx.lineTo(pad.left + cw, y); ctx.stroke();
        ctx.setLineDash([]);
        ctx.fillStyle = color;
        ctx.font = '9px monospace';
        ctx.fillText(label, pad.left + 2, y - 2);
      }
    }
  }

  // Grid lines
  ctx.strokeStyle = 'rgba(255,255,255,0.06)';
  ctx.lineWidth = 0.5;
  for (let i = 0; i <= 4; i++) {
    const y = pad.top + (ch / 4) * i;
    ctx.beginPath(); ctx.moveTo(pad.left, y); ctx.lineTo(pad.left + cw, y); ctx.stroke();
  }

  // Y axis labels
  ctx.fillStyle = '#555570';
  ctx.font = '10px monospace';
  ctx.textAlign = 'right';
  for (let i = 0; i <= 4; i++) {
    const val = yMax - ((yMax - yMin) / 4) * i;
    const y = pad.top + (ch / 4) * i;
    ctx.fillText(val.toFixed(0) + '°', pad.left - 4, y + 3);
  }

  // X axis labels
  ctx.textAlign = 'center';
  const ticks = 6;
  for (let i = 0; i <= ticks; i++) {
    const t = xMin + ((xMax - xMin) / ticks) * i;
    const x = pad.left + (cw / ticks) * i;
    const d = new Date(t);
    const label = d.getHours().toString().padStart(2,'0') + ':' + d.getMinutes().toString().padStart(2,'0');
    ctx.fillText(label, x, h - 4);
  }

  // Draw lines
  for (const s of series) {
    if (s.data.length < 2) continue;
    ctx.strokeStyle = s.color;
    ctx.lineWidth = 1.5;
    ctx.beginPath();
    for (let i = 0; i < s.data.length; i++) {
      const px = pad.left + ((s.data[i].x - xMin) / (xMax - xMin)) * cw;
      const py = pad.top + ch - ((s.data[i].y - yMin) / (yMax - yMin)) * ch;
      if (i === 0) ctx.moveTo(px, py); else ctx.lineTo(px, py);
    }
    ctx.stroke();
  }
}

async function loadSystemChart() {
  const resp = await fetch(`/api/system-history?hours=${currentHours}`);
  const data = await resp.json();
  if (data.error) return;

  const avgSeries = { label: 'Avg', color: '#00d4ff',
    data: data.map(d => ({x: new Date(d.bucket).getTime(), y: d.avg_temp})) };
  const worstSeries = { label: 'Worst', color: '#ff6b6b',
    data: data.map(d => ({x: new Date(d.bucket).getTime(), y: d.worst_temp})) };

  const canvas = document.getElementById('chart-system');
  drawLineChart(canvas, [avgSeries, worstSeries]);

  // Stats
  if (data.length) {
    const avgTemps = data.map(d => d.avg_temp);
    const worstTemps = data.map(d => d.worst_temp);
    document.getElementById('stats-system').innerHTML =
      `<span>Avg temp: <span class="val">${(avgTemps.reduce((a,b)=>a+b,0)/avgTemps.length).toFixed(1)}°C</span></span>` +
      `<span>Peak: <span class="val">${Math.max(...worstTemps).toFixed(1)}°C</span></span>` +
      `<span>Min: <span class="val">${Math.min(...avgTemps).toFixed(1)}°C</span></span>` +
      `<span>Samples: <span class="val">${data.length}</span></span>` +
      `<span style="color:var(--accent)">&#9473; Avg</span>` +
      `<span style="color:#ff6b6b">&#9473; Worst</span>`;
  }
}

async function loadSensorCharts() {
  const sensorsResp = await fetch('/api/sensors');
  const sensors = await sensorsResp.json();
  // Group sensors — skip individual cores for the trend view, show key sensors
  const keySensors = sensors.filter(s =>
    s.includes('Package') || s.includes('RTX') || s.includes('NVMe') ||
    s.includes('VRM') || s.includes('PCH') || s.includes('SYSTIN') ||
    s.includes('CPUTIN') || s.includes('Board Zone')
  );

  const grid = document.getElementById('sensor-charts');
  grid.innerHTML = '';

  const resp = await fetch(`/api/history?hours=${currentHours}`);
  const allData = await resp.json();
  if (allData.error) return;

  // Group by sensor
  const bySensor = {};
  for (const row of allData) {
    if (!keySensors.includes(row.sensor)) continue;
    if (!bySensor[row.sensor]) bySensor[row.sensor] = { rows: [], grp: row.grp,
      warn: row.warn, high: row.high, critical: row.critical, shutdown: row.shutdown };
    bySensor[row.sensor].rows.push(row);
  }

  for (const [sensor, info] of Object.entries(bySensor)) {
    const panel = document.createElement('div');
    panel.className = 'chart-panel';

    const h2 = document.createElement('h2');
    h2.textContent = sensor;
    panel.appendChild(h2);

    const canvas = document.createElement('canvas');
    canvas.className = 'chart-canvas';
    canvas.style.height = '160px';
    panel.appendChild(canvas);

    const stats = document.createElement('div');
    stats.className = 'stats-row';
    panel.appendChild(stats);

    grid.appendChild(panel);

    const series = [{
      label: sensor,
      color: getColor(sensor),
      data: info.rows.map(r => ({x: new Date(r.bucket).getTime(), y: r.temp})),
    }];

    requestAnimationFrame(() => {
      drawLineChart(canvas, series, {
        thresholds: [
          [info.warn, 'rgba(230,230,25,0.4)', 'warn'],
          [info.high, 'rgba(255,153,0,0.4)', 'high'],
          [info.critical, 'rgba(255,38,38,0.5)', 'crit'],
        ]
      });

      const temps = info.rows.map(r => r.temp);
      if (temps.length) {
        const avg = (temps.reduce((a,b)=>a+b,0) / temps.length).toFixed(1);
        stats.innerHTML =
          `<span>Avg: <span class="val">${avg}°C</span></span>` +
          `<span>Peak: <span class="val">${Math.max(...temps).toFixed(1)}°C</span></span>` +
          `<span>Min: <span class="val">${Math.min(...temps).toFixed(1)}°C</span></span>`;
      }
    });
  }
}

async function loadAll() {
  await Promise.all([loadSystemChart(), loadSensorCharts()]);
}

loadAll();
// Auto-refresh every 30s
setInterval(loadAll, 30000);
</script>
</body>
</html>
"""


class MonitorHandler(BaseHTTPRequestHandler):
    state: SensorState  # set on the class before serving

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        if path == '/' or path == '/index.html':
            self._serve_dashboard()
        elif path == '/trends':
            self._serve_trends()
        elif path == '/stream':
            self._serve_sse()
        elif path == '/snapshot':
            self._serve_json()
        elif path == '/api/history':
            self._serve_history(parsed.query)
        elif path == '/api/system-history':
            self._serve_system_history(parsed.query)
        elif path == '/api/sensors':
            self._serve_sensors()
        else:
            self.send_error(404)

    def _serve_dashboard(self):
        body = DASHBOARD_HTML.encode('utf-8')
        self.send_response(200)
        self.send_header('Content-Type', 'text/html; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-cache')
        self.end_headers()
        self.wfile.write(body)

    def _serve_json(self):
        snap = self.state.get_snapshot()
        body = json.dumps(snap).encode('utf-8')
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-cache')
        self.end_headers()
        self.wfile.write(body)

    def _serve_sse(self):
        self.send_response(200)
        self.send_header('Content-Type', 'text/event-stream')
        self.send_header('Cache-Control', 'no-cache')
        self.send_header('Connection', 'keep-alive')
        self.send_header('Access-Control-Allow-Origin', '*')
        self.end_headers()

        ev = self.state.subscribe()
        try:
            while True:
                ev.wait(timeout=10)
                ev.clear()
                snap = self.state.get_snapshot()
                if not snap:
                    continue
                payload = json.dumps(snap, separators=(',', ':'))
                self.wfile.write(f"data: {payload}\n\n".encode('utf-8'))
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            self.state.unsubscribe(ev)

    def _serve_history(self, query_string: str):
        params = parse_qs(query_string)
        sensor = params.get("sensor", [None])[0]
        hours = float(params.get("hours", ["1"])[0])
        try:
            data = query_history(sensor=sensor, hours=hours)
            self._json_response(data)
        except Exception as e:
            self._json_response({"error": str(e)}, status=500)

    def _serve_system_history(self, query_string: str):
        params = parse_qs(query_string)
        hours = float(params.get("hours", ["24"])[0])
        try:
            data = query_system_history(hours=hours)
            self._json_response(data)
        except Exception as e:
            self._json_response({"error": str(e)}, status=500)

    def _serve_sensors(self):
        try:
            data = query_sensors_list()
            self._json_response(data)
        except Exception as e:
            self._json_response({"error": str(e)}, status=500)

    def _json_response(self, data, status=200):
        body = json.dumps(data).encode('utf-8')
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-cache')
        self.send_header('Access-Control-Allow-Origin', '*')
        self.end_headers()
        self.wfile.write(body)

    def _serve_trends(self):
        body = TRENDS_HTML.encode('utf-8')
        self.send_response(200)
        self.send_header('Content-Type', 'text/html; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-cache')
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        # Suppress per-request logging; only log errors
        if args and '200' not in str(args[0]):
            super().log_message(format, *args)


class ThreadedHTTPServer(HTTPServer):
    """Handle each request in a new thread for SSE concurrency."""
    def process_request(self, request, client_address):
        t = threading.Thread(target=self.process_request_thread,
                             args=(request, client_address), daemon=True)
        t.start()

    def process_request_thread(self, request, client_address):
        try:
            self.finish_request(request, client_address)
        except Exception:
            self.handle_error(request, client_address)
        finally:
            self.shutdown_request(request)


def main():
    parser = argparse.ArgumentParser(description="System Monitor — Web Dashboard")
    parser.add_argument("--port", type=int, default=8080, help="HTTP port (default: 8080)")
    parser.add_argument("--bind", default="0.0.0.0", help="Bind address (default: 0.0.0.0)")
    parser.add_argument("--interval", type=float, default=2.0, help="Poll interval seconds (default: 2)")
    args = parser.parse_args()

    state = SensorState(interval=args.interval)
    state.start()

    MonitorHandler.state = state

    server = ThreadedHTTPServer((args.bind, args.port), MonitorHandler)
    print(f"System Monitor Web — http://{args.bind}:{args.port}/")
    print(f"  Polling every {args.interval}s, streaming via SSE")
    print(f"  Endpoints: /  /stream  /snapshot")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down.")
        state.stop()
        server.shutdown()


if __name__ == "__main__":
    main()
