#!/usr/bin/env python3
"""Homelab Monitor — unified dashboard for network devices, power usage, and EV charging."""

import os
import sys
import json
import time
import sqlite3
import logging
import asyncio
import threading
from datetime import datetime, timedelta, timezone

from flask import Flask, jsonify, render_template, request, g
from apscheduler.schedulers.background import BackgroundScheduler

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
DB_PATH = os.environ.get("DB_PATH", "/data/homelab-monitor.db")
SENSE_EMAIL = os.environ.get("SENSE_EMAIL", "")
SENSE_PASSWORD = os.environ.get("SENSE_PASSWORD", "")
UNIFI_HOST = os.environ.get("UNIFI_HOST", "192.168.1.1")
UNIFI_SSH_USER = os.environ.get("UNIFI_SSH_USER", "root")
UNIFI_SSH_KEY = os.environ.get("UNIFI_SSH_KEY", "/app/ssh/id_ed25519")
ELECTRICITY_RATE = float(os.environ.get("ELECTRICITY_RATE", "0.12"))  # $/kWh
SENSE_POLL_INTERVAL = int(os.environ.get("SENSE_POLL_INTERVAL", "60"))
UNIFI_POLL_INTERVAL = int(os.environ.get("UNIFI_POLL_INTERVAL", "30"))

# EV device labels: device_id → friendly name
EV_DEVICE_LABELS = {
    "b21d9ba9": "Tesla (Dad's)",
    "category-ev": "Chevy Bolt",
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("homelab-monitor")

app = Flask(__name__)

# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------
def get_db():
    if "db" not in g:
        g.db = sqlite3.connect(DB_PATH)
        g.db.row_factory = sqlite3.Row
    return g.db

@app.teardown_appcontext
def close_db(exc):
    db = g.pop("db", None)
    if db:
        db.close()

def db_conn():
    """Standalone DB connection for background threads."""
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()

    c.execute("""CREATE TABLE IF NOT EXISTS network_devices (
        mac TEXT PRIMARY KEY,
        name TEXT,
        hostname TEXT,
        oui TEXT,
        ip TEXT,
        is_wired INTEGER,
        first_seen INTEGER,
        last_seen INTEGER,
        is_online INTEGER DEFAULT 0
    )""")

    # Add new columns to network_devices (safe ALTER TABLE for existing DBs)
    new_net_cols = [
        ("network", "TEXT", "''"),
        ("network_id", "TEXT", "''"),
        ("last_ip", "TEXT", "''"),
        ("essid", "TEXT", "''"),
        ("ap_mac", "TEXT", "''"),
        ("rx_bytes", "INTEGER", "0"),
        ("tx_bytes", "INTEGER", "0"),
        ("uptime", "INTEGER", "0"),
        ("note", "TEXT", "''"),
        ("fixed_ip", "TEXT", "''"),
        ("signal", "INTEGER", "0"),
    ]
    existing_cols = {row[1] for row in c.execute("PRAGMA table_info(network_devices)").fetchall()}
    for col_name, col_type, col_default in new_net_cols:
        if col_name not in existing_cols:
            c.execute(f"ALTER TABLE network_devices ADD COLUMN {col_name} {col_type} DEFAULT {col_default}")
            log.info("Added column network_devices.%s", col_name)

    c.execute("""CREATE TABLE IF NOT EXISTS network_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        mac TEXT,
        event_type TEXT,  -- 'connect' or 'disconnect'
        timestamp INTEGER,
        ip TEXT,
        name TEXT
    )""")

    c.execute("""CREATE TABLE IF NOT EXISTS power_readings (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        timestamp INTEGER,
        total_watts REAL,
        solar_watts REAL,
        device_data TEXT  -- JSON blob of per-device watts
    )""")

    c.execute("""CREATE TABLE IF NOT EXISTS sense_devices (
        device_id TEXT PRIMARY KEY,
        name TEXT,
        icon TEXT,
        last_watts REAL,
        last_seen INTEGER,
        is_on INTEGER DEFAULT 0
    )""")

    c.execute("""CREATE TABLE IF NOT EXISTS ev_sessions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        device_id TEXT,
        start_time INTEGER,
        end_time INTEGER,
        total_kwh REAL DEFAULT 0,
        estimated_cost REAL DEFAULT 0,
        peak_watts REAL DEFAULT 0,
        is_active INTEGER DEFAULT 1
    )""")

    c.execute("""CREATE TABLE IF NOT EXISTS ev_readings (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        session_id INTEGER,
        timestamp INTEGER,
        watts REAL,
        FOREIGN KEY(session_id) REFERENCES ev_sessions(id)
    )""")

    # New: per-device power history table
    c.execute("""CREATE TABLE IF NOT EXISTS device_power_history (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        device_id TEXT,
        timestamp INTEGER,
        watts REAL
    )""")
    # Index for efficient per-device queries
    c.execute("CREATE INDEX IF NOT EXISTS idx_dph_device_ts ON device_power_history(device_id, timestamp)")

    conn.commit()
    conn.close()
    log.info("Database initialized at %s", DB_PATH)


# ---------------------------------------------------------------------------
# Sense Energy Monitor Poller
# ---------------------------------------------------------------------------
class SensePoller:
    def __init__(self):
        self.sense = None
        self.authenticated = False
        self.ev_device_ids = set()  # Will be populated from Sense
        self.lock = threading.Lock()

    async def _authenticate(self):
        from sense_energy import ASyncSenseable
        self.sense = ASyncSenseable()
        await self.sense.authenticate(SENSE_EMAIL, SENSE_PASSWORD)
        self.authenticated = True
        log.info("Sense authenticated, monitor_id=%s", self.sense.sense_monitor_id)

    async def _poll(self):
        if not self.authenticated:
            await self._authenticate()

        try:
            await self.sense.update_realtime()
        except Exception as e:
            log.warning("Sense realtime failed: %s, re-authenticating...", e)
            self.authenticated = False
            await self._authenticate()
            await self.sense.update_realtime()

        now = int(time.time())
        total_w = self.sense.active_power or 0
        solar_w = self.sense.active_solar_power or 0
        active_names = self.sense.active_devices or []

        # Build per-device watts lookup from realtime data (has actual wattage)
        realtime_devices = {}
        if hasattr(self.sense, '_realtime') and isinstance(self.sense._realtime, dict):
            for rd in self.sense._realtime.get('devices', []):
                if isinstance(rd, dict) and 'name' in rd:
                    realtime_devices[rd['name']] = rd

        # Fetch full device list periodically to update catalog
        try:
            await self.sense.fetch_devices()
        except Exception as e:
            log.debug("fetch_devices error: %s", e)

        conn = db_conn()
        c = conn.cursor()

        # Update sense_devices table and build per-device power snapshot
        device_power = {}
        for d in (self.sense.devices if isinstance(self.sense.devices, list) else
                  list(self.sense.devices) if hasattr(self.sense.devices, '__iter__') else []):
            did = getattr(d, 'id', None) or (d.get('id') if isinstance(d, dict) else None)
            name = getattr(d, 'name', None) or (d.get('name') if isinstance(d, dict) else '?')
            icon = getattr(d, 'icon', None) or (d.get('icon') if isinstance(d, dict) else '?')
            is_on = 1 if name in active_names else 0
            # Get real-time watts from realtime data (not catalog)
            rt = realtime_devices.get(name)
            watts = rt.get('w', 0) if rt else 0

            if did:
                c.execute("""INSERT INTO sense_devices (device_id, name, icon, last_watts, last_seen, is_on)
                             VALUES (?, ?, ?, ?, ?, ?)
                             ON CONFLICT(device_id) DO UPDATE SET
                             name=excluded.name, icon=excluded.icon,
                             last_watts=excluded.last_watts, last_seen=excluded.last_seen,
                             is_on=excluded.is_on""",
                          (did, name, icon, watts, now, is_on))
                device_power[name] = watts

                # Store per-device power history
                if is_on and watts > 0:
                    c.execute("INSERT INTO device_power_history (device_id, timestamp, watts) VALUES (?, ?, ?)",
                              (did, now, watts))

                # Track EV devices — use known IDs plus auto-detect
                if did in EV_DEVICE_LABELS or icon == 'car' or 'ev' in did.lower() or 'vehicle' in name.lower() or 'tesla' in name.lower():
                    self.ev_device_ids.add(did)

        # Store power reading
        c.execute("INSERT INTO power_readings (timestamp, total_watts, solar_watts, device_data) VALUES (?, ?, ?, ?)",
                  (now, total_w, solar_w, json.dumps(device_power)))

        # EV charging session tracking — per device
        for ev_id in self.ev_device_ids:
            c.execute("SELECT name FROM sense_devices WHERE device_id = ?", (ev_id,))
            row = c.fetchone()
            ev_name = row["name"] if row else ev_id
            is_charging = ev_name in active_names

            # Get current active session for THIS specific device
            c.execute("SELECT id, peak_watts, total_kwh FROM ev_sessions WHERE device_id = ? AND is_active = 1",
                      (ev_id,))
            session = c.fetchone()

            if is_charging:
                ev_watts = device_power.get(ev_name, 0)

                if session:
                    new_peak = max(session["peak_watts"] or 0, ev_watts)
                    kwh_increment = ev_watts * (SENSE_POLL_INTERVAL / 3600.0) / 1000.0
                    new_kwh = (session["total_kwh"] or 0) + kwh_increment
                    new_cost = new_kwh * ELECTRICITY_RATE
                    c.execute("UPDATE ev_sessions SET peak_watts=?, total_kwh=?, estimated_cost=? WHERE id=?",
                              (new_peak, new_kwh, new_cost, session["id"]))
                    c.execute("INSERT INTO ev_readings (session_id, timestamp, watts) VALUES (?, ?, ?)",
                              (session["id"], now, ev_watts))
                else:
                    c.execute("INSERT INTO ev_sessions (device_id, start_time, peak_watts, is_active) VALUES (?, ?, ?, 1)",
                              (ev_id, now, ev_watts))
                    sess_id = c.lastrowid
                    c.execute("INSERT INTO ev_readings (session_id, timestamp, watts) VALUES (?, ?, ?)",
                              (sess_id, now, ev_watts))
                    label = EV_DEVICE_LABELS.get(ev_id, ev_name)
                    log.info("EV charging started: %s (%s)", label, ev_id)
            else:
                if session:
                    c.execute("UPDATE ev_sessions SET end_time=?, is_active=0 WHERE id=?",
                              (now, session["id"]))
                    label = EV_DEVICE_LABELS.get(ev_id, ev_name)
                    log.info("EV charging ended: %s (%.2f kWh, $%.2f)",
                             label, session["total_kwh"] or 0,
                             (session["total_kwh"] or 0) * ELECTRICITY_RATE)

        conn.commit()
        conn.close()
        log.debug("Sense poll: %.0fW total, %d active devices", total_w, len(active_names))

    def poll(self):
        with self.lock:
            try:
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)
                loop.run_until_complete(self._poll())
                loop.close()
            except Exception as e:
                log.error("Sense poll error: %s", e, exc_info=True)


# ---------------------------------------------------------------------------
# UniFi Network Poller (via SSH + MongoDB)
# ---------------------------------------------------------------------------
class UniFiPoller:
    def __init__(self):
        self.ssh = None
        self.lock = threading.Lock()

    def _connect(self):
        import paramiko
        self.ssh = paramiko.SSHClient()
        self.ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        self.ssh.connect(UNIFI_HOST, username=UNIFI_SSH_USER, key_filename=UNIFI_SSH_KEY, timeout=10)
        log.info("SSH connected to UDM SE at %s", UNIFI_HOST)

    def _query_clients(self):
        if not self.ssh or not self.ssh.get_transport() or not self.ssh.get_transport().is_active():
            self._connect()

        # Query clients + wlan config (for SSID mapping) + network config (for VLAN names)
        cmd = '''mongo --quiet 127.0.0.1:27117/ace --eval '
            var wlans = {};
            db.wlanconf.find({},{name:1}).forEach(function(w){ wlans[w._id.str] = w.name; });
            var nets = {};
            db.networkconf.find({},{name:1,vlan:1}).forEach(function(n){ nets[n._id.str] = n.name; });
            var clients = db.user.find({}, {
                name:1, hostname:1, mac:1, ip:1, last_ip:1, last_seen:1,
                is_wired:1, oui:1,
                last_connection_network_name:1, last_connection_network_id:1,
                essid:1, wlanconf_id:1,
                last_uplink_mac:1, last_uplink_name:1,
                rx_bytes:1, tx_bytes:1,
                uptime:1, _uptime_by_uap:1, _uptime_by_ugw:1,
                note:1, noted:1, fixed_ip:1, use_fixedip:1,
                signal:1, rssi:1, last_radio:1,
                dev_cat:1, dev_vendor:1, os_name:1,
                disconnect_timestamp:1
            }).toArray();
            clients.forEach(function(c){
                if(c.wlanconf_id && wlans[c.wlanconf_id]) c.essid = wlans[c.wlanconf_id];
            });
            print(JSON.stringify(clients));
        ' '''
        _, stdout, stderr = self.ssh.exec_command(cmd, timeout=15)
        output = stdout.read().decode().strip()
        if not output:
            err = stderr.read().decode().strip()
            log.warning("UniFi mongo query returned no data: %s", err)
            return []

        try:
            return json.loads(output)
        except json.JSONDecodeError:
            log.warning("UniFi JSON parse error, output: %s", output[:200])
            return []

    def poll(self):
        with self.lock:
            try:
                clients = self._query_clients()
                if not clients:
                    return

                now = int(time.time())
                threshold = now - 300  # 5 minutes = online
                conn = db_conn()
                c = conn.cursor()

                # Get current known-online devices
                c.execute("SELECT mac, is_online FROM network_devices")
                prev_state = {row["mac"]: row["is_online"] for row in c.fetchall()}

                current_macs = set()
                for client in clients:
                    mac = client.get("mac", "").lower()
                    if not mac:
                        continue
                    current_macs.add(mac)

                    name = client.get("name", "") or ""
                    hostname = client.get("hostname", "") or ""
                    oui = client.get("oui", "") or ""
                    ip = client.get("ip", "") or ""
                    last_ip = client.get("last_ip", "") or ""
                    # Use last_ip as fallback when ip is empty
                    effective_ip = ip or last_ip
                    is_wired = 1 if client.get("is_wired") else 0
                    last_seen = client.get("last_seen", 0)
                    if isinstance(last_seen, dict):
                        last_seen = last_seen.get("$numberLong", 0)
                    last_seen = int(last_seen)
                    is_online = 1 if last_seen >= threshold else 0

                    # New fields — use actual UniFi field names
                    network = client.get("last_connection_network_name", "") or client.get("network", "") or ""
                    network_id = client.get("last_connection_network_id", "") or client.get("network_id", "") or ""
                    essid = client.get("essid", "") or ""
                    ap_mac = client.get("last_uplink_mac", "") or client.get("ap_mac", "") or ""
                    rx_bytes = int(client.get("rx_bytes", 0) or 0)
                    tx_bytes = int(client.get("tx_bytes", 0) or 0)
                    # Uptime: prefer device uptime, fallback to UAP/UGW uptime
                    uptime_val = client.get("uptime", 0) or client.get("_uptime_by_uap", 0) or client.get("_uptime_by_ugw", 0) or 0
                    uptime_val = int(uptime_val)
                    note = client.get("note", "") or client.get("noted", "") or ""
                    fixed_ip = client.get("fixed_ip", "") or ""
                    signal = int(client.get("signal", 0) or client.get("rssi", 0) or 0)

                    c.execute("""INSERT INTO network_devices
                                 (mac, name, hostname, oui, ip, is_wired, first_seen, last_seen, is_online,
                                  network, network_id, last_ip, essid, ap_mac, rx_bytes, tx_bytes,
                                  uptime, note, fixed_ip, signal)
                                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                 ON CONFLICT(mac) DO UPDATE SET
                                 name=CASE WHEN excluded.name != '' THEN excluded.name ELSE network_devices.name END,
                                 hostname=CASE WHEN excluded.hostname != '' THEN excluded.hostname ELSE network_devices.hostname END,
                                 oui=CASE WHEN excluded.oui != '' THEN excluded.oui ELSE network_devices.oui END,
                                 ip=CASE WHEN excluded.ip != '' THEN excluded.ip ELSE network_devices.ip END,
                                 is_wired=excluded.is_wired,
                                 last_seen=excluded.last_seen,
                                 is_online=excluded.is_online,
                                 network=CASE WHEN excluded.network != '' THEN excluded.network ELSE network_devices.network END,
                                 network_id=CASE WHEN excluded.network_id != '' THEN excluded.network_id ELSE network_devices.network_id END,
                                 last_ip=CASE WHEN excluded.last_ip != '' THEN excluded.last_ip ELSE network_devices.last_ip END,
                                 essid=CASE WHEN excluded.essid != '' THEN excluded.essid ELSE network_devices.essid END,
                                 ap_mac=CASE WHEN excluded.ap_mac != '' THEN excluded.ap_mac ELSE network_devices.ap_mac END,
                                 rx_bytes=excluded.rx_bytes,
                                 tx_bytes=excluded.tx_bytes,
                                 uptime=excluded.uptime,
                                 note=CASE WHEN excluded.note != '' THEN excluded.note ELSE network_devices.note END,
                                 fixed_ip=CASE WHEN excluded.fixed_ip != '' THEN excluded.fixed_ip ELSE network_devices.fixed_ip END,
                                 signal=excluded.signal""",
                              (mac, name, hostname, oui, effective_ip, is_wired, last_seen, last_seen, is_online,
                               network, network_id, last_ip, essid, ap_mac, rx_bytes, tx_bytes,
                               uptime_val, note, fixed_ip, signal))

                    # Detect state changes
                    was_online = prev_state.get(mac, 0)
                    if is_online and not was_online:
                        display = name or hostname or mac
                        c.execute("INSERT INTO network_events (mac, event_type, timestamp, ip, name) VALUES (?, 'connect', ?, ?, ?)",
                                  (mac, now, effective_ip, display))
                        log.info("Device connected: %s (%s) %s", display, mac, effective_ip)
                    elif not is_online and was_online:
                        display = name or hostname or mac
                        c.execute("INSERT INTO network_events (mac, event_type, timestamp, ip, name) VALUES (?, 'disconnect', ?, ?, ?)",
                                  (mac, now, effective_ip, display))
                        log.info("Device disconnected: %s (%s)", display, mac)

                # Mark devices not in current list as offline
                for mac, was_online in prev_state.items():
                    if mac not in current_macs and was_online:
                        c.execute("UPDATE network_devices SET is_online = 0 WHERE mac = ?", (mac,))
                        c.execute("SELECT name, hostname FROM network_devices WHERE mac = ?", (mac,))
                        r = c.fetchone()
                        display = (r["name"] or r["hostname"] or mac) if r else mac
                        c.execute("INSERT INTO network_events (mac, event_type, timestamp, ip, name) VALUES (?, 'disconnect', ?, '', ?)",
                                  (mac, now, display))

                conn.commit()
                conn.close()
                online_count = sum(1 for cl in clients if int(cl.get("last_seen", 0) if not isinstance(cl.get("last_seen"), dict) else cl.get("last_seen", {}).get("$numberLong", 0)) >= threshold)
                log.debug("UniFi poll: %d total clients, %d online", len(clients), online_count)

            except Exception as e:
                log.error("UniFi poll error: %s", e, exc_info=True)
                self.ssh = None  # Force reconnect


# ---------------------------------------------------------------------------
# Flask Routes
# ---------------------------------------------------------------------------
@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/network/devices")
def api_network_devices():
    db = get_db()
    devices = db.execute("""
        SELECT mac, name, hostname, oui, ip, is_wired, first_seen, last_seen, is_online,
               network, network_id, last_ip, essid, ap_mac, rx_bytes, tx_bytes,
               uptime, note, fixed_ip, signal
        FROM network_devices ORDER BY is_online DESC, last_seen DESC
    """).fetchall()
    return jsonify([dict(d) for d in devices])


@app.route("/api/network/events")
def api_network_events():
    db = get_db()
    limit = int(os.environ.get("EVENT_LIMIT", "100"))
    events = db.execute("""
        SELECT mac, event_type, timestamp, ip, name
        FROM network_events ORDER BY timestamp DESC LIMIT ?
    """, (limit,)).fetchall()
    return jsonify([dict(e) for e in events])


@app.route("/api/power/current")
def api_power_current():
    db = get_db()
    reading = db.execute("SELECT * FROM power_readings ORDER BY timestamp DESC LIMIT 1").fetchone()
    devices = db.execute("SELECT * FROM sense_devices ORDER BY is_on DESC, name").fetchall()
    return jsonify({
        "reading": dict(reading) if reading else None,
        "devices": [dict(d) for d in devices],
        "rate": ELECTRICITY_RATE
    })


@app.route("/api/power/history")
def api_power_history():
    db = get_db()
    hours = int(os.environ.get("HISTORY_HOURS", "24"))
    since = int(time.time()) - hours * 3600
    readings = db.execute("""
        SELECT timestamp, total_watts, solar_watts FROM power_readings
        WHERE timestamp > ? ORDER BY timestamp
    """, (since,)).fetchall()
    return jsonify([dict(r) for r in readings])


@app.route("/api/power/device_history")
def api_power_device_history():
    """Per-device power history. Query params: device_id, hours (default 24)."""
    db = get_db()
    device_id = request.args.get("device_id", "")
    hours = int(request.args.get("hours", "24"))
    since = int(time.time()) - hours * 3600

    if not device_id:
        return jsonify({"error": "device_id required"}), 400

    readings = db.execute("""
        SELECT timestamp, watts FROM device_power_history
        WHERE device_id = ? AND timestamp > ?
        ORDER BY timestamp
    """, (device_id, since)).fetchall()

    # Compute cost estimate
    total_kwh = sum(r["watts"] * (SENSE_POLL_INTERVAL / 3600.0) / 1000.0 for r in readings)
    cost = total_kwh * ELECTRICITY_RATE

    # Get device name
    dev = db.execute("SELECT name FROM sense_devices WHERE device_id = ?", (device_id,)).fetchone()
    dev_name = dev["name"] if dev else device_id

    return jsonify({
        "device_id": device_id,
        "device_name": dev_name,
        "hours": hours,
        "readings": [dict(r) for r in readings],
        "total_kwh": round(total_kwh, 3),
        "estimated_cost": round(cost, 2),
        "rate": ELECTRICITY_RATE
    })


def _ev_label(device_id, device_name):
    """Return the friendly EV label for a device."""
    return EV_DEVICE_LABELS.get(device_id, device_name or "EV")


@app.route("/api/ev/sessions")
def api_ev_sessions():
    db = get_db()
    device_id_filter = request.args.get("device_id", "")
    if device_id_filter:
        sessions = db.execute("""
            SELECT es.*, sd.name as device_name
            FROM ev_sessions es
            LEFT JOIN sense_devices sd ON es.device_id = sd.device_id
            WHERE es.device_id = ?
            ORDER BY es.start_time DESC LIMIT 50
        """, (device_id_filter,)).fetchall()
    else:
        sessions = db.execute("""
            SELECT es.*, sd.name as device_name
            FROM ev_sessions es
            LEFT JOIN sense_devices sd ON es.device_id = sd.device_id
            ORDER BY es.start_time DESC LIMIT 50
        """).fetchall()

    result = []
    for s in sessions:
        d = dict(s)
        d["ev_label"] = _ev_label(d["device_id"], d.get("device_name"))
        result.append(d)
    return jsonify(result)


@app.route("/api/ev/current")
def api_ev_current():
    db = get_db()
    # Return ALL active charging sessions (could be both cars at once)
    active_sessions = db.execute("""
        SELECT es.*, sd.name as device_name
        FROM ev_sessions es
        LEFT JOIN sense_devices sd ON es.device_id = sd.device_id
        WHERE es.is_active = 1
    """).fetchall()

    results = []
    for session in active_sessions:
        readings = db.execute("""
            SELECT timestamp, watts FROM ev_readings
            WHERE session_id = ? ORDER BY timestamp
        """, (session["id"],)).fetchall()
        d = dict(session)
        d["ev_label"] = _ev_label(d["device_id"], d.get("device_name"))
        results.append({
            "session": d,
            "readings": [dict(r) for r in readings]
        })

    return jsonify({
        "active_sessions": results,
        "rate": ELECTRICITY_RATE
    })


@app.route("/api/ev/stats")
def api_ev_stats():
    db = get_db()
    since = int(time.time()) - 30 * 86400
    device_id_filter = request.args.get("device_id", "")

    if device_id_filter:
        stats = db.execute("""
            SELECT COUNT(*) as session_count,
                   COALESCE(SUM(total_kwh), 0) as total_kwh,
                   COALESCE(SUM(estimated_cost), 0) as total_cost,
                   COALESCE(AVG(total_kwh), 0) as avg_kwh_per_session,
                   COALESCE(MAX(peak_watts), 0) as max_peak_watts
            FROM ev_sessions WHERE start_time > ? AND is_active = 0 AND device_id = ?
        """, (since, device_id_filter)).fetchone()
    else:
        stats = db.execute("""
            SELECT COUNT(*) as session_count,
                   COALESCE(SUM(total_kwh), 0) as total_kwh,
                   COALESCE(SUM(estimated_cost), 0) as total_cost,
                   COALESCE(AVG(total_kwh), 0) as avg_kwh_per_session,
                   COALESCE(MAX(peak_watts), 0) as max_peak_watts
            FROM ev_sessions WHERE start_time > ? AND is_active = 0
        """, (since,)).fetchone()

    return jsonify(dict(stats))


@app.route("/api/ev/devices")
def api_ev_devices():
    """Return known EV devices with labels."""
    db = get_db()
    devices = []
    for dev_id, label in EV_DEVICE_LABELS.items():
        row = db.execute("SELECT * FROM sense_devices WHERE device_id = ?", (dev_id,)).fetchone()
        devices.append({
            "device_id": dev_id,
            "label": label,
            "sense_name": row["name"] if row else None,
            "is_on": row["is_on"] if row else 0,
            "last_watts": row["last_watts"] if row else 0,
        })
    return jsonify(devices)


@app.route("/api/status")
def api_status():
    db = get_db()
    online = db.execute("SELECT COUNT(*) as c FROM network_devices WHERE is_online = 1").fetchone()["c"]
    total_devices = db.execute("SELECT COUNT(*) as c FROM network_devices").fetchone()["c"]
    last_power = db.execute("SELECT timestamp FROM power_readings ORDER BY timestamp DESC LIMIT 1").fetchone()
    last_unifi = db.execute("SELECT timestamp FROM network_events ORDER BY timestamp DESC LIMIT 1").fetchone()
    active_ev = db.execute("SELECT COUNT(*) as c FROM ev_sessions WHERE is_active = 1").fetchone()["c"]
    return jsonify({
        "network_online": online,
        "network_total": total_devices,
        "last_power_reading": last_power["timestamp"] if last_power else None,
        "last_network_event": last_unifi["timestamp"] if last_unifi else None,
        "ev_charging": active_ev > 0,
        "ev_charging_count": active_ev,
        "uptime": int(time.time() - app.config.get("start_time", time.time())),
        "timestamp": int(time.time())
    })


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def start_pollers():
    scheduler = BackgroundScheduler()

    if SENSE_EMAIL and SENSE_PASSWORD:
        sense = SensePoller()
        scheduler.add_job(sense.poll, 'interval', seconds=SENSE_POLL_INTERVAL,
                          id='sense_poll', max_instances=1, next_run_time=datetime.now())
        log.info("Sense poller started (every %ds)", SENSE_POLL_INTERVAL)
    else:
        log.warning("Sense credentials not configured, skipping power monitoring")

    if os.path.exists(UNIFI_SSH_KEY):
        unifi = UniFiPoller()
        scheduler.add_job(unifi.poll, 'interval', seconds=UNIFI_POLL_INTERVAL,
                          id='unifi_poll', max_instances=1, next_run_time=datetime.now())
        log.info("UniFi poller started (every %ds)", UNIFI_POLL_INTERVAL)
    else:
        log.warning("UniFi SSH key not found at %s, skipping network monitoring", UNIFI_SSH_KEY)

    scheduler.start()
    return scheduler


if __name__ == "__main__":
    init_db()
    app.config["start_time"] = time.time()
    scheduler = start_pollers()
    try:
        app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8097")), debug=False)
    finally:
        scheduler.shutdown()
