#!/usr/bin/env python3
"""
System Monitor Collector — headless daemon that polls sensors and writes to PostgreSQL.

Runs as a systemd service. No GUI, no web — just data capture.

Usage:
    python3 system_monitor_collector.py [--interval SECS] [--db-host HOST] [--db-port PORT]
"""

import argparse
import logging
import os
import signal
import sys
import time

import psycopg2
import psycopg2.extras

from system_monitor import (
    gather_all,
    gather_gpu_extra,
    compute_overall_ratio,
)

log = logging.getLogger("sysmon-collector")


def connect_db(host: str, port: int, user: str, password: str, dbname: str):
    """Connect with retry loop for service startup ordering."""
    for attempt in range(30):
        try:
            conn = psycopg2.connect(
                host=host, port=port, user=user, password=password, dbname=dbname
            )
            conn.autocommit = True
            log.info("Connected to PostgreSQL at %s:%d/%s", host, port, dbname)
            return conn
        except psycopg2.OperationalError as e:
            if attempt < 29:
                log.warning("DB connect attempt %d failed: %s — retrying in 2s", attempt + 1, e)
                time.sleep(2)
            else:
                raise


def write_snapshot(conn, readings, gpu_info, overall_ratio, avg_temp, worst):
    """Write one poll cycle to the database."""
    cur = conn.cursor()
    ts = "now()"

    # Sensor readings — batch insert
    if readings:
        values = []
        for r in readings:
            values.append((
                r.label, r.group, r.temp,
                r.profile.status(r.temp),
                round(r.profile.ratio(r.temp), 4),
                r.profile.warn, r.profile.high,
                r.profile.critical, r.profile.shutdown,
            ))
        psycopg2.extras.execute_values(
            cur,
            """INSERT INTO sysmon.readings
               (sensor, grp, temp, status, ratio, warn_t, high_t, critical_t, shutdown_t)
               VALUES %s""",
            values,
        )

    # GPU snapshot
    if gpu_info and gpu_info.get("power_draw", 0) > 0:
        cur.execute(
            """INSERT INTO sysmon.gpu_snapshots
               (power_draw, power_limit, mem_used, mem_total, fan_speed, gpu_util, mem_util)
               VALUES (%s, %s, %s, %s, %s, %s, %s)""",
            (
                round(gpu_info.get("power_draw", 0), 1),
                round(gpu_info.get("power_limit", 0), 1),
                round(gpu_info.get("mem_used", 0), 2),
                round(gpu_info.get("mem_total", 0), 2),
                gpu_info.get("fan_speed", 0),
                gpu_info.get("gpu_util", 0),
                gpu_info.get("mem_util", 0),
            ),
        )

    # System snapshot
    cur.execute(
        """INSERT INTO sysmon.system_snapshots
           (overall_ratio, avg_temp, worst_sensor, worst_temp, worst_status)
           VALUES (%s, %s, %s, %s, %s)""",
        (
            round(overall_ratio, 4),
            round(avg_temp, 1),
            worst.label if worst else None,
            worst.temp if worst else None,
            worst.profile.status(worst.temp) if worst else None,
        ),
    )


def purge_old_data(conn, days: int = 90):
    """Run retention purge."""
    try:
        cur = conn.cursor()
        cur.execute("SELECT sysmon.purge_old_data(%s)", (days,))
        log.info("Purged data older than %d days", days)
    except Exception as e:
        log.warning("Purge failed: %s", e)


def main():
    parser = argparse.ArgumentParser(description="System Monitor Collector")
    parser.add_argument("--interval", type=float, default=2.0, help="Poll interval seconds (default: 2)")
    parser.add_argument("--db-host", default=os.environ.get("SYSMON_DB_HOST", "localhost"), help="PostgreSQL host")
    parser.add_argument("--db-port", type=int, default=int(os.environ.get("SYSMON_DB_PORT", "5432")), help="PostgreSQL port")
    parser.add_argument("--db-user", default=os.environ.get("SYSMON_DB_USER", "sysmon"), help="PostgreSQL user")
    parser.add_argument("--db-password", default=os.environ.get("SYSMON_DB_PASSWORD", ""), help="PostgreSQL password")
    parser.add_argument("--db-name", default=os.environ.get("SYSMON_DB_NAME", "sysmon"), help="PostgreSQL database")
    parser.add_argument("--retention-days", type=int, default=90, help="Days of data to keep (default: 90)")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    conn = connect_db(args.db_host, args.db_port, args.db_user, args.db_password, args.db_name)

    running = True
    def on_signal(signum, frame):
        nonlocal running
        log.info("Received signal %d, shutting down", signum)
        running = False

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    poll_count = 0
    purge_interval = 3600  # purge check every hour
    polls_per_purge = int(purge_interval / args.interval)

    log.info("Collector started — polling every %.1fs, retention %d days", args.interval, args.retention_days)

    while running:
        try:
            readings = gather_all()
            if not readings:
                time.sleep(args.interval)
                continue

            gpu_info = gather_gpu_extra()
            overall = compute_overall_ratio(readings)
            avg = sum(r.temp for r in readings) / len(readings)
            worst = max(readings, key=lambda r: r.profile.ratio(r.temp))

            write_snapshot(conn, readings, gpu_info, overall, avg, worst)

            poll_count += 1
            if poll_count % polls_per_purge == 0:
                purge_old_data(conn, args.retention_days)

        except psycopg2.OperationalError:
            log.warning("DB connection lost — reconnecting")
            try:
                conn.close()
            except Exception:
                pass
            try:
                conn = connect_db(args.db_host, args.db_port, args.db_user, args.db_password, args.db_name)
            except Exception as e:
                log.error("Reconnect failed: %s", e)
                time.sleep(10)
                continue

        except Exception:
            log.exception("Poll error")

        time.sleep(args.interval)

    log.info("Collector stopped")
    conn.close()


if __name__ == "__main__":
    main()
