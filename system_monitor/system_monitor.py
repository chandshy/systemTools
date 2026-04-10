#!/usr/bin/env python3
"""
System Component Monitor — GTK3 GUI with thermal gradient indicators.

Monitors all hardware components (CPU, GPU, NVMe, motherboard) with
per-component thresholds based on manufacturer specs. Shows a unified
overall health icon using a green->yellow->red gradient.

Supports desktop notifications for warnings and auto-shutdown at critical temps.

Usage:
    python3 system_monitor.py [--interval SECS] [--no-shutdown]
"""

import argparse
import math
import os
import subprocess
import sys
import time
from collections import deque
from dataclasses import dataclass
from typing import Optional

import gi

gi.require_version("Gtk", "3.0")
gi.require_version("Gdk", "3.0")
from gi.repository import Gdk, GLib, Gtk

import psutil

try:
    import pynvml

    HAS_NVML = True
except ImportError:
    HAS_NVML = False


# ---------------------------------------------------------------------------
# Thermal profiles — based on manufacturer specs / datasheets
# ---------------------------------------------------------------------------

@dataclass
class ThermalProfile:
    name: str
    warn: float
    high: float
    critical: float
    shutdown: float

    def status(self, temp: float) -> str:
        if temp >= self.shutdown:
            return "SHUTDOWN"
        if temp >= self.critical:
            return "CRITICAL"
        if temp >= self.high:
            return "HOT"
        if temp >= self.warn:
            return "WARM"
        return "OK"

    def ratio(self, temp: float) -> float:
        return max(0.0, min(1.0, temp / self.shutdown))


# Intel i9-14900K: Tjunction max 100C, throttle at 100C
CPU_PROFILE = ThermalProfile("CPU Package", warn=70, high=80, critical=95, shutdown=100)
CPU_CORE_PROFILE = ThermalProfile("CPU Core", warn=70, high=80, critical=95, shutdown=100)

# RTX 4090: target 84C, hard throttle ~90C
GPU_PROFILE = ThermalProfile("GPU", warn=70, high=80, critical=88, shutdown=93)

# WD_BLACK SN850X: rated max 70C sustained, firmware crit 93.85C
NVME_PROFILE = ThermalProfile("NVMe", warn=55, high=65, critical=75, shutdown=85)

# Motherboard / VRM general
BOARD_PROFILE = ThermalProfile("Board", warn=60, high=70, critical=85, shutdown=95)

# PCH runs warmer
PCH_PROFILE = ThermalProfile("PCH", warn=65, high=75, critical=90, shutdown=100)


# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------

@dataclass
class SensorReading:
    label: str
    temp: float
    profile: ThermalProfile
    group: str  # "cpu", "gpu", "nvme", "board"


# ---------------------------------------------------------------------------
# Sensor collection
# ---------------------------------------------------------------------------

def gather_cpu_temps() -> list[SensorReading]:
    readings = []
    try:
        all_temps = psutil.sensors_temperatures()
    except Exception:
        return readings

    for entry in all_temps.get("coretemp", []):
        name = entry.label or "CPU"
        if "Package" in name:
            readings.append(SensorReading(name, entry.current, CPU_PROFILE, "cpu"))
        else:
            readings.append(SensorReading(name, entry.current, CPU_CORE_PROFILE, "cpu_cores"))
    return readings


def gather_board_temps() -> list[SensorReading]:
    readings = []
    try:
        all_temps = psutil.sensors_temperatures()
    except Exception:
        return readings

    for entry in all_temps.get("nct6798", []):
        name = entry.label or ""
        if not name or entry.current <= 0 or entry.current > 127:
            continue
        if "Calibration" in name or "CPU_MAX" in name or "PCH_CPU" in name:
            continue
        # Only include known-connected sensors; AUXTIN0-2,4 are floating
        # on the Z790 Dark Hero. AUXTIN3 tracks real board temp.
        if name.startswith("AUXTIN") and name != "AUXTIN3":
            continue

        if "PCH" in name:
            readings.append(SensorReading(name, entry.current, PCH_PROFILE, "board"))
        elif name in ("SYSTIN", "CPUTIN"):
            readings.append(SensorReading(name, entry.current, BOARD_PROFILE, "board"))
        elif name == "PECI Agent 0":
            readings.append(SensorReading("VRM (PECI)", entry.current, BOARD_PROFILE, "board"))
        elif name == "AUXTIN3" and entry.current > 15:
            readings.append(SensorReading("Board Zone (AUX3)", entry.current, BOARD_PROFILE, "board"))

    for entry in all_temps.get("acpitz", []):
        if entry.current > 0:
            readings.append(SensorReading("ACPI Zone", entry.current, BOARD_PROFILE, "board"))

    return readings


def gather_nvme_temps() -> list[SensorReading]:
    readings = []
    try:
        all_temps = psutil.sensors_temperatures()
    except Exception:
        return readings

    drive_idx = 0
    for label in sorted(all_temps.keys()):
        if not label.startswith("nvme"):
            continue
        for entry in all_temps[label]:
            drive_idx += 1
            readings.append(SensorReading(
                f"NVMe Drive {drive_idx}",
                entry.current,
                NVME_PROFILE,
                "nvme",
            ))
    return readings


def gather_gpu_temps() -> list[SensorReading]:
    readings = []
    if not HAS_NVML:
        return readings
    try:
        pynvml.nvmlInit()
        count = pynvml.nvmlDeviceGetCount()
        for i in range(count):
            handle = pynvml.nvmlDeviceGetHandleByIndex(i)
            temp = pynvml.nvmlDeviceGetTemperature(handle, pynvml.NVML_TEMPERATURE_GPU)
            name = pynvml.nvmlDeviceGetName(handle)
            if isinstance(name, bytes):
                name = name.decode()
            readings.append(SensorReading(name, float(temp), GPU_PROFILE, "gpu"))
        pynvml.nvmlShutdown()
    except Exception:
        pass
    return readings


def gather_gpu_extra() -> dict:
    info = {}
    if not HAS_NVML:
        return info
    try:
        pynvml.nvmlInit()
        handle = pynvml.nvmlDeviceGetHandleByIndex(0)
        info["power_draw"] = pynvml.nvmlDeviceGetPowerUsage(handle) / 1000.0
        info["power_limit"] = pynvml.nvmlDeviceGetEnforcedPowerLimit(handle) / 1000.0
        mem = pynvml.nvmlDeviceGetMemoryInfo(handle)
        info["mem_used"] = mem.used / (1024 ** 3)
        info["mem_total"] = mem.total / (1024 ** 3)
        try:
            info["fan_speed"] = pynvml.nvmlDeviceGetFanSpeed(handle)
        except Exception:
            info["fan_speed"] = 0
        util = pynvml.nvmlDeviceGetUtilizationRates(handle)
        info["gpu_util"] = util.gpu
        info["mem_util"] = util.memory
        pynvml.nvmlShutdown()
    except Exception:
        pass
    return info


def gather_all() -> list[SensorReading]:
    return gather_cpu_temps() + gather_gpu_temps() + gather_nvme_temps() + gather_board_temps()


def compute_overall_ratio(readings: list[SensorReading]) -> float:
    if not readings:
        return 0.0
    total_weight = 0.0
    weighted_sum = 0.0
    for r in readings:
        if "Package" in r.label or r.group == "gpu":
            w = 3.0
        elif r.group == "nvme":
            w = 2.0
        elif r.group in ("cpu", "cpu_cores"):
            w = 0.5
        else:
            w = 1.0
        weighted_sum += r.profile.ratio(r.temp) * w
        total_weight += w
    return weighted_sum / total_weight if total_weight > 0 else 0.0


# ---------------------------------------------------------------------------
# Color helpers
# ---------------------------------------------------------------------------

def temp_color(ratio: float) -> tuple[float, float, float]:
    ratio = max(0.0, min(1.0, ratio))
    if ratio < 0.5:
        t = ratio * 2.0
        return (t, 1.0, 0.0)
    else:
        t = (ratio - 0.5) * 2.0
        return (1.0, 1.0 - t, 0.0)


def status_color(status: str) -> tuple[float, float, float]:
    return {
        "OK": (0.2, 0.8, 0.2),
        "WARM": (0.9, 0.9, 0.1),
        "HOT": (1.0, 0.6, 0.0),
        "CRITICAL": (1.0, 0.15, 0.15),
        "SHUTDOWN": (0.8, 0.0, 0.0),
    }.get(status, (0.5, 0.5, 0.5))


def hex_color(r, g, b):
    return f"#{int(r*255):02x}{int(g*255):02x}{int(b*255):02x}"


# ---------------------------------------------------------------------------
# GTK3 custom drawing widgets
# ---------------------------------------------------------------------------

HISTOGRAM_MAX_SAMPLES = 300  # 10 minutes at 2s poll


class TempBar(Gtk.DrawingArea):
    def __init__(self):
        super().__init__()
        self._history: deque[float] = deque(maxlen=HISTOGRAM_MAX_SAMPLES)
        self._profile = CPU_PROFILE
        self.set_size_request(200, 28)
        self.set_hexpand(True)
        self.connect("draw", self._on_draw)

    def set_value(self, temp: float, profile: ThermalProfile):
        self._profile = profile
        self._history.append(temp)
        self.queue_draw()

    def _on_draw(self, widget, cr):
        alloc = widget.get_allocation()
        w, h = alloc.width, alloc.height
        radius = 4

        # Background track
        cr.set_source_rgba(0.15, 0.15, 0.25, 1.0)
        self._rrect(cr, 0, 0, w, h, radius)
        cr.fill()

        samples = list(self._history)
        if not samples:
            return

        n = len(samples)
        bar_w = max(1.0, w / HISTOGRAM_MAX_SAMPLES)

        # Draw each sample as a vertical bar, right-aligned (newest on right)
        x_offset = w - n * bar_w
        for i, temp in enumerate(samples):
            ratio = self._profile.ratio(temp)
            bar_h = max(1.0, ratio * h)
            x = x_offset + i * bar_w
            r, g, b = temp_color(ratio)
            cr.set_source_rgba(r, g, b, 0.85)
            cr.rectangle(x, h - bar_h, bar_w - 0.5, bar_h)
            cr.fill()

        # Threshold lines
        for thresh, rgba in [(self._profile.warn, (1, 1, 1, 0.15)),
                              (self._profile.high, (1, 1, 0, 0.25)),
                              (self._profile.critical, (1, 0.3, 0, 0.35))]:
            y = h - (thresh / self._profile.shutdown) * h
            if 0 < y < h:
                cr.set_source_rgba(*rgba)
                cr.set_line_width(1)
                cr.move_to(0, y)
                cr.line_to(w, y)
                cr.stroke()

    @staticmethod
    def _rrect(cr, x, y, w, h, r):
        cr.new_sub_path()
        cr.arc(x + w - r, y + r, r, -math.pi / 2, 0)
        cr.arc(x + w - r, y + h - r, r, 0, math.pi / 2)
        cr.arc(x + r, y + h - r, r, math.pi / 2, math.pi)
        cr.arc(x + r, y + r, r, math.pi, 3 * math.pi / 2)
        cr.close_path()


class OverallIndicator(Gtk.DrawingArea):
    def __init__(self):
        super().__init__()
        self._ratio = 0.0
        self.set_size_request(80, 80)
        self.connect("draw", self._on_draw)

    def set_ratio(self, ratio: float):
        self._ratio = ratio
        self.queue_draw()

    def _on_draw(self, widget, cr):
        import cairo
        alloc = widget.get_allocation()
        cx, cy = alloc.width / 2, alloc.height / 2
        radius = min(cx, cy) - 4
        r, g, b = temp_color(self._ratio)

        # Outer glow
        glow = cairo.RadialGradient(cx, cy, radius * 0.6, cx, cy, radius + 8)
        glow.add_color_stop_rgba(0, r, g, b, 0.6)
        glow.add_color_stop_rgba(1, r, g, b, 0.0)
        cr.set_source(glow)
        cr.arc(cx, cy, radius + 8, 0, 2 * math.pi)
        cr.fill()

        # Main circle
        inner = cairo.RadialGradient(cx - radius * 0.3, cy - radius * 0.3, 0, cx, cy, radius)
        inner.add_color_stop_rgba(0, min(1, r + 0.3), min(1, g + 0.3), min(1, b + 0.3), 0.95)
        inner.add_color_stop_rgba(1, r * 0.7, g * 0.7, 0.0, 0.95)
        cr.set_source(inner)
        cr.arc(cx, cy, radius, 0, 2 * math.pi)
        cr.fill()

        # Ring
        cr.set_source_rgba(r, g, b, 0.8)
        cr.set_line_width(2)
        cr.arc(cx, cy, radius, 0, 2 * math.pi)
        cr.stroke()

        # Sweep arc
        cr.set_line_width(4)
        cr.set_source_rgba(1, 1, 1, 0.3)
        cr.arc(cx, cy, radius - 3, -math.pi / 2, -math.pi / 2 + self._ratio * 2 * math.pi)
        cr.stroke()


# ---------------------------------------------------------------------------
# Main window — built once, updated in place
# ---------------------------------------------------------------------------

GROUP_TITLES = {
    "cpu": "CPU Package — i9-14900K",
    "cpu_cores": "CPU Cores — P-cores / E-cores",
    "gpu": "GPU — NVIDIA RTX 4090",
    "nvme": "NVMe — WD_BLACK SN850X (×4)",
    "board": "Motherboard / PCH / VRM",
}

GPU_DETAIL_FIELDS = ["Power", "VRAM", "Fan", "GPU Util", "Mem Util"]

CSS = b"""
window { background-color: #1a1a2e; }
label { color: #e0e0e0; }
checkbutton label { color: #aaaaaa; font-size: 9pt; }
checkbutton { margin-left: 8px; }
separator { background-color: #333355; min-height: 1px; }
.group-frame { background-color: #1f1f35; border-radius: 6px; padding: 8px; }
"""


SUSTAINED_READINGS_REQUIRED = 3  # consecutive polls above shutdown threshold before triggering


class SystemMonitorWindow(Gtk.Window):
    def __init__(self, interval: float, allow_shutdown: bool, allow_warnings: bool):
        super().__init__(title="System Monitor")
        self.interval_ms = int(interval * 1000)
        self.allow_shutdown = allow_shutdown
        self.allow_warnings = allow_warnings
        self.shutdown_triggered = False
        self.warning_notified: set[str] = set()
        self._built = False
        self._shutdown_strike_counts: dict[str, int] = {}  # label -> consecutive shutdown readings

        # Widget storage — populated on first build
        self._sensor_rows: dict[str, tuple[Gtk.Label, TempBar, Gtk.Label]] = {}
        self._gpu_detail_labels: dict[str, Gtk.Label] = {}
        self._overall_indicator: Optional[OverallIndicator] = None
        self._overall_temp_lbl: Optional[Gtk.Label] = None
        self._overall_status_lbl: Optional[Gtk.Label] = None

        self.set_default_size(1400, 900)
        self.set_border_width(12)

        # CSS
        css = Gtk.CssProvider()
        css.load_from_data(CSS)
        Gtk.StyleContext.add_provider_for_screen(
            Gdk.Screen.get_default(), css, Gtk.STYLE_PROVIDER_PRIORITY_APPLICATION
        )

        # Placeholder until first build
        self._root_box = Gtk.Box(orientation=Gtk.Orientation.VERTICAL)
        self._scroll = Gtk.ScrolledWindow()
        self._scroll.set_policy(Gtk.PolicyType.AUTOMATIC, Gtk.PolicyType.AUTOMATIC)
        self._scroll.add(self._root_box)
        self.add(self._scroll)

        GLib.timeout_add(self.interval_ms, self._poll)
        GLib.idle_add(self._poll)

    # -- one-time build of all widgets from an initial reading list ----------

    def _build_ui(self, readings: list[SensorReading], gpu_info: dict):
        # === Top banner: indicator + info + legend + toggles ===
        banner = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=16)
        banner.set_margin_bottom(8)

        self._overall_indicator = OverallIndicator()
        banner.pack_start(self._overall_indicator, False, False, 0)

        info_box = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=2)
        info_box.set_valign(Gtk.Align.CENTER)
        lbl = Gtk.Label()
        lbl.set_markup("<span size='18000' weight='bold' color='#00d4ff'>System Health</span>")
        lbl.set_halign(Gtk.Align.START)
        info_box.pack_start(lbl, False, False, 0)

        self._overall_temp_lbl = Gtk.Label()
        self._overall_temp_lbl.set_halign(Gtk.Align.START)
        info_box.pack_start(self._overall_temp_lbl, False, False, 0)

        self._overall_status_lbl = Gtk.Label()
        self._overall_status_lbl.set_halign(Gtk.Align.START)
        info_box.pack_start(self._overall_status_lbl, False, False, 0)

        banner.pack_start(info_box, True, True, 0)

        ctrl_box = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=2)
        ctrl_box.set_valign(Gtk.Align.CENTER)
        self._chk_warnings = Gtk.CheckButton(label="Desktop Warnings")
        self._chk_warnings.set_active(self.allow_warnings)
        self._chk_warnings.connect("toggled", self._on_toggle_warnings)
        ctrl_box.pack_start(self._chk_warnings, False, False, 0)
        self._chk_shutdown = Gtk.CheckButton(label="Auto-Shutdown")
        self._chk_shutdown.set_active(self.allow_shutdown)
        self._chk_shutdown.connect("toggled", self._on_toggle_shutdown)
        ctrl_box.pack_start(self._chk_shutdown, False, False, 0)
        banner.pack_end(ctrl_box, False, False, 0)

        legend = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=8)
        legend.set_valign(Gtk.Align.CENTER)
        for txt, clr in [("OK", "#33cc33"), ("WARM", "#e6e619"),
                          ("HOT", "#ff9900"), ("CRIT", "#ff2626"), ("SHUT", "#cc0000")]:
            l = Gtk.Label()
            l.set_markup(f"<span size='7500' color='{clr}'>\u25cf {txt}</span>")
            legend.pack_start(l, False, False, 0)
        banner.pack_end(legend, False, False, 12)

        self._root_box.pack_start(banner, False, False, 0)

        sep = Gtk.Separator(orientation=Gtk.Orientation.HORIZONTAL)
        sep.set_margin_bottom(6)
        self._root_box.pack_start(sep, False, False, 0)

        # === Group readings ===
        grouped: dict[str, list[SensorReading]] = {}
        for r in readings:
            grouped.setdefault(r.group, []).append(r)

        # Split CPU cores into two halves for the top two panels
        all_cores = grouped.get("cpu_cores", [])
        mid = len(all_cores) // 2
        cores_left = all_cores[:mid]
        cores_right = all_cores[mid:]

        # === 4-panel grid: 2 cols × 2 rows, all expand equally ===
        grid = Gtk.Grid()
        grid.set_column_spacing(12)
        grid.set_row_spacing(8)
        grid.set_column_homogeneous(True)
        grid.set_row_homogeneous(True)
        grid.set_vexpand(True)
        grid.set_hexpand(True)

        # Top-left: CPU Cores (first half)
        panel_cores_l = self._build_group(
            "cpu_cores", cores_left, title_override="CPU Cores — P-cores")
        grid.attach(panel_cores_l, 0, 0, 1, 1)

        # Top-right: CPU Cores (second half)
        panel_cores_r = self._build_group(
            "cpu_cores", cores_right, title_override="CPU Cores — E-cores")
        grid.attach(panel_cores_r, 1, 0, 1, 1)

        # Bottom-left: GPU + NVMe stacked
        bottom_left = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=6)
        bottom_left.set_vexpand(True)
        if "gpu" in grouped:
            panel_gpu = self._build_group("gpu", grouped["gpu"], gpu_info=gpu_info)
            bottom_left.pack_start(panel_gpu, False, False, 0)
        if "nvme" in grouped:
            panel_nvme = self._build_group("nvme", grouped["nvme"])
            bottom_left.pack_start(panel_nvme, True, True, 0)
        grid.attach(bottom_left, 0, 1, 1, 1)

        # Bottom-right: CPU Package + Board stacked
        bottom_right = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=6)
        bottom_right.set_vexpand(True)
        if "cpu" in grouped:
            panel_cpu = self._build_group("cpu", grouped["cpu"])
            bottom_right.pack_start(panel_cpu, False, False, 0)
        if "board" in grouped:
            panel_board = self._build_group("board", grouped["board"])
            bottom_right.pack_start(panel_board, True, True, 0)
        grid.attach(bottom_right, 1, 1, 1, 1)

        self._root_box.pack_start(grid, True, True, 0)

        self._root_box.show_all()
        self._built = True

    def _build_group(self, group: str, readings: list[SensorReading],
                     gpu_info: Optional[dict] = None,
                     title_override: Optional[str] = None) -> Gtk.Box:
        frame = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=4)
        frame.get_style_context().add_class("group-frame")
        frame.set_margin_start(4)
        frame.set_margin_end(4)
        frame.set_margin_top(4)

        title = title_override or GROUP_TITLES.get(group, group)
        header = Gtk.Label()
        header.set_markup(
            f"<span size='12000' weight='bold' color='#00d4ff'>{title}</span>"
        )
        header.set_halign(Gtk.Align.START)
        header.set_margin_bottom(4)
        frame.pack_start(header, False, False, 0)

        compact = group == "cpu_cores"
        for r in readings:
            row = self._build_sensor_row(r, compact=compact)
            frame.pack_start(row, False, False, 0)

        # GPU extra details inline with its group
        if gpu_info:
            sep = Gtk.Separator(orientation=Gtk.Orientation.HORIZONTAL)
            sep.set_margin_top(4)
            sep.set_margin_bottom(2)
            frame.pack_start(sep, False, False, 0)
            self._build_gpu_details_into(frame)

        return frame

    def _build_sensor_row(self, reading: SensorReading, compact: bool = False) -> Gtk.Box:
        outer = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=1 if compact else 2)
        outer.set_margin_top(1 if compact else 2)
        outer.set_margin_bottom(1 if compact else 2)

        # Top line: name | temp | status | thresholds
        top = Gtk.Box(spacing=6)

        name_lbl = Gtk.Label(label=reading.label)
        name_lbl.set_halign(Gtk.Align.START)
        name_lbl.set_size_request(120 if compact else 180, -1)
        name_lbl.set_ellipsize(Pango.EllipsizeMode.END if hasattr(Pango, 'EllipsizeMode') else 3)

        temp_lbl = Gtk.Label()
        temp_lbl.set_halign(Gtk.Align.END)
        temp_lbl.set_size_request(60, -1)

        status_lbl = Gtk.Label()
        status_lbl.set_halign(Gtk.Align.CENTER)
        status_lbl.set_size_request(55, -1)

        top.pack_start(name_lbl, False, False, 0)
        top.pack_start(temp_lbl, False, False, 0)
        top.pack_start(status_lbl, False, False, 0)

        if not compact:
            p = reading.profile
            thresh_lbl = Gtk.Label()
            thresh_lbl.set_markup(
                f"<span size='7500' color='#555555'>"
                f"W:{p.warn:.0f}  H:{p.high:.0f}  C:{p.critical:.0f}  S:{p.shutdown:.0f}</span>"
            )
            thresh_lbl.set_halign(Gtk.Align.END)
            top.pack_end(thresh_lbl, False, False, 0)

        outer.pack_start(top, False, False, 0)

        # Full-width histogram — shorter for compact core rows
        bar = TempBar()
        bar.set_size_request(-1, 16 if compact else 28)
        outer.pack_start(bar, True, True, 0)

        self._sensor_rows[reading.label] = (temp_lbl, bar, status_lbl)
        return outer

    def _build_gpu_details_into(self, parent: Gtk.Box):
        grid = Gtk.Grid()
        grid.set_column_spacing(16)
        grid.set_row_spacing(2)

        for idx, field_name in enumerate(GPU_DETAIL_FIELDS):
            col = idx % 3
            row = idx // 3

            cell = Gtk.Box(spacing=6)
            name_lbl = Gtk.Label()
            name_lbl.set_markup(f"<span size='8500' color='#888888'>{field_name}</span>")
            name_lbl.set_halign(Gtk.Align.START)

            val_lbl = Gtk.Label()
            val_lbl.set_halign(Gtk.Align.START)

            cell.pack_start(name_lbl, False, False, 0)
            cell.pack_start(val_lbl, False, False, 0)
            grid.attach(cell, col, row, 1, 1)

            key = field_name.lower().replace(" ", "_")
            self._gpu_detail_labels[key] = val_lbl

        parent.pack_start(grid, False, False, 0)

    # -- toggle handlers -------------------------------------------------------

    def _on_toggle_warnings(self, button):
        self.allow_warnings = button.get_active()
        if not self.allow_warnings:
            self.warning_notified.clear()

    def _on_toggle_shutdown(self, button):
        self.allow_shutdown = button.get_active()
        if not self.allow_shutdown:
            self._shutdown_strike_counts.clear()

    # -- periodic update -----------------------------------------------------

    def _poll(self) -> bool:
        readings = gather_all()
        if not readings:
            return True
        gpu_info = gather_gpu_extra()

        if not self._built:
            self._build_ui(readings, gpu_info)

        # Update sensor rows
        for r in readings:
            widgets = self._sensor_rows.get(r.label)
            if not widgets:
                continue
            temp_lbl, bar, status_lbl = widgets

            color = hex_color(*temp_color(r.profile.ratio(r.temp)))
            temp_lbl.set_markup(f"<span size='10000' weight='bold' color='{color}'>{r.temp:.1f}°C</span>")
            bar.set_value(r.temp, r.profile)

            st = r.profile.status(r.temp)
            sc = hex_color(*status_color(st))
            status_lbl.set_markup(f"<span size='8500' weight='bold' color='{sc}'>{st}</span>")

            if self.allow_warnings and st in ("CRITICAL", "SHUTDOWN") and r.label not in self.warning_notified:
                self.warning_notified.add(r.label)
                self._notify(r.label, r.temp, st, r.profile)

        # Overall
        overall_ratio = compute_overall_ratio(readings)
        self._overall_indicator.set_ratio(overall_ratio)

        max_r = max(readings, key=lambda r: r.profile.ratio(r.temp))
        worst = max_r.profile.status(max_r.temp)
        oc = hex_color(*temp_color(overall_ratio))
        sc = hex_color(*status_color(worst))
        avg = sum(r.temp for r in readings) / len(readings)

        self._overall_temp_lbl.set_markup(
            f"<span size='10000' color='{oc}'>Avg: {avg:.1f}°C  |  "
            f"Worst: {max_r.label} @ {max_r.temp:.1f}°C</span>"
        )
        self._overall_status_lbl.set_markup(
            f"<span size='11000' weight='bold' color='{sc}'>{worst}</span>"
        )

        # GPU details
        if gpu_info and self._gpu_detail_labels:
            self._update_gpu_details(gpu_info)

        # Shutdown check — require SUSTAINED_READINGS_REQUIRED consecutive polls
        if self.allow_shutdown and not self.shutdown_triggered:
            active_labels = set()
            for r in readings:
                if r.profile.status(r.temp) == "SHUTDOWN":
                    active_labels.add(r.label)
                    self._shutdown_strike_counts[r.label] = \
                        self._shutdown_strike_counts.get(r.label, 0) + 1
                    if self._shutdown_strike_counts[r.label] >= SUSTAINED_READINGS_REQUIRED:
                        self.shutdown_triggered = True
                        self._trigger_shutdown(r)
                        break
            # Reset counters for sensors that dropped back below threshold
            for label in list(self._shutdown_strike_counts):
                if label not in active_labels:
                    del self._shutdown_strike_counts[label]

        return True

    def _update_gpu_details(self, info: dict):
        if "power" in self._gpu_detail_labels:
            draw = info.get("power_draw", 0)
            limit = info.get("power_limit", 0)
            ratio = draw / limit if limit > 0 else 0
            c = "#33cc33" if ratio < 0.7 else "#e6e619" if ratio < 0.9 else "#ff4444"
            self._gpu_detail_labels["power"].set_markup(
                f"<span size='9000' color='{c}'>{draw:.0f}W / {limit:.0f}W</span>")

        if "vram" in self._gpu_detail_labels:
            used, total = info.get("mem_used", 0), info.get("mem_total", 0)
            ratio = used / total if total > 0 else 0
            c = "#33cc33" if ratio < 0.7 else "#e6e619" if ratio < 0.9 else "#ff4444"
            self._gpu_detail_labels["vram"].set_markup(
                f"<span size='9000' color='{c}'>{used:.1f} / {total:.1f} GB</span>")

        if "fan" in self._gpu_detail_labels:
            self._gpu_detail_labels["fan"].set_markup(
                f"<span size='9000' color='#aaaaaa'>{info.get('fan_speed', 0)}%</span>")

        if "gpu_util" in self._gpu_detail_labels:
            u = info.get("gpu_util", 0)
            c = "#33cc33" if u < 70 else "#e6e619" if u < 90 else "#ff4444"
            self._gpu_detail_labels["gpu_util"].set_markup(
                f"<span size='9000' color='{c}'>{u}%</span>")

        if "mem_util" in self._gpu_detail_labels:
            u = info.get("mem_util", 0)
            c = "#33cc33" if u < 70 else "#e6e619" if u < 90 else "#ff4444"
            self._gpu_detail_labels["mem_util"].set_markup(
                f"<span size='9000' color='{c}'>{u}%</span>")

    def _notify(self, sensor: str, temp: float, status: str, profile: ThermalProfile):
        try:
            subprocess.Popen([
                "notify-send",
                "--urgency=critical",
                "--icon=dialog-warning",
                f"THERMAL {status}: {sensor}",
                f"{temp:.1f}°C — critical: {profile.critical:.0f}°C / shutdown: {profile.shutdown:.0f}°C",
            ])
        except Exception:
            pass

    def _trigger_shutdown(self, reading: SensorReading):
        COUNTDOWN_SECS = 30

        dialog = Gtk.Dialog(
            title="EMERGENCY SHUTDOWN",
            transient_for=self,
            modal=True,
        )
        dialog.set_default_size(450, -1)
        dialog.set_border_width(12)
        dialog.add_button("Cancel", Gtk.ResponseType.CANCEL)
        dialog.add_button("Shutdown Now", Gtk.ResponseType.OK)

        content = dialog.get_content_area()
        content.set_spacing(8)

        # Warning header
        header_lbl = Gtk.Label()
        header_lbl.set_markup(
            f"<span size='16000' weight='bold' color='#ff2626'>"
            f"THERMAL EMERGENCY — {GLib.markup_escape_text(reading.label)}</span>"
        )
        content.pack_start(header_lbl, False, False, 0)

        # Live temperature label (updated each tick)
        temp_lbl = Gtk.Label()
        content.pack_start(temp_lbl, False, False, 0)

        # Threshold info
        thresh_lbl = Gtk.Label()
        thresh_lbl.set_markup(
            f"<span size='10000' color='#cccccc'>"
            f"Shutdown threshold: {reading.profile.shutdown:.0f}°C  |  "
            f"Sustained for {SUSTAINED_READINGS_REQUIRED} polls</span>"
        )
        content.pack_start(thresh_lbl, False, False, 0)

        # Progress bar (counts down)
        progress = Gtk.ProgressBar()
        progress.set_show_text(True)
        progress.set_fraction(1.0)
        content.pack_start(progress, False, False, 4)

        # Instruction
        hint_lbl = Gtk.Label()
        hint_lbl.set_markup(
            "<span size='9000' color='#aaaaaa'>Press Cancel to abort shutdown</span>"
        )
        content.pack_start(hint_lbl, False, False, 0)

        content.show_all()

        countdown = [COUNTDOWN_SECS]

        def _update_labels():
            # Re-read the sensor for a live temp
            live_temp = reading.temp
            for r in gather_all():
                if r.label == reading.label:
                    live_temp = r.temp
                    break
            color = "#ff2626" if live_temp >= reading.profile.shutdown else "#e6e619"
            temp_lbl.set_markup(
                f"<span size='14000' weight='bold' color='{color}'>"
                f"{live_temp:.1f}°C</span>"
            )
            frac = max(0.0, countdown[0] / COUNTDOWN_SECS)
            progress.set_fraction(frac)
            progress.set_text(f"Shutting down in {countdown[0]}s")

        _update_labels()

        def tick():
            countdown[0] -= 1
            if countdown[0] <= 0:
                dialog.response(Gtk.ResponseType.OK)
                return False
            _update_labels()
            return True

        GLib.timeout_add(1000, tick)
        response = dialog.run()
        dialog.destroy()

        if response == Gtk.ResponseType.OK:
            subprocess.run(["sudo", "shutdown", "-h", "now"])
        else:
            # User cancelled — reset so it can re-trigger if temps stay high
            self.shutdown_triggered = False
            self._shutdown_strike_counts.clear()


# Needed for set_ellipsize
try:
    from gi.repository import Pango
except Exception:
    pass


def main():
    parser = argparse.ArgumentParser(description="System Component Monitor GUI")
    parser.add_argument("--interval", type=float, default=2.0, help="Poll interval seconds (default: 2)")
    parser.add_argument("--no-shutdown", action="store_true", help="Disable auto-shutdown")
    parser.add_argument("--no-warnings", action="store_true", help="Disable desktop warning notifications")
    parser.add_argument("--monitor-only", action="store_true", help="Disable both warnings and auto-shutdown")
    args = parser.parse_args()

    if args.monitor_only:
        args.no_shutdown = True
        args.no_warnings = True

    win = SystemMonitorWindow(
        interval=args.interval,
        allow_shutdown=not args.no_shutdown,
        allow_warnings=not args.no_warnings,
    )
    win.connect("destroy", Gtk.main_quit)
    win.show_all()
    Gtk.main()


if __name__ == "__main__":
    main()
