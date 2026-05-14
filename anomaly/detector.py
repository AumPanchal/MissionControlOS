import redis
import json
import time
import os
import socket
from collections import deque

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
r = redis.from_url(REDIS_URL, decode_responses=True)

CONSUMER_NAME = f"anomaly-{socket.gethostname()}"
GROUP_NAME = "anomaly-detectors"
SOURCE_STREAM = "mission:stream"

# Severity levels
INFO, WARN, CRIT = "INFO", "WARNING", "CRITICAL"

# Track recent warnings per vehicle for escalation
recent_warnings = {}  # vehicle_id -> deque of timestamps
ESCALATION_WINDOW = 30  # seconds
ESCALATION_THRESHOLD = 3  # warnings within window = CRITICAL

# Prevent alert spam: don't repeat the same alert key within N seconds
last_alert_time = {}  # alert_key -> timestamp
ALERT_COOLDOWN = 10

def emit_alert(severity, vehicle_id, code, message, raw_metric=None):
    """Publish to pub/sub for live UI + append to event log stream for history."""
    key = f"{vehicle_id}:{code}"
    now = time.time()
    if key in last_alert_time and now - last_alert_time[key] < ALERT_COOLDOWN:
        return
    last_alert_time[key] = now

    # Track warnings for escalation
    if severity == WARN:
        dq = recent_warnings.setdefault(vehicle_id, deque())
        dq.append(now)
        # Drop anything outside the window
        while dq and now - dq[0] > ESCALATION_WINDOW:
            dq.popleft()
        if len(dq) >= ESCALATION_THRESHOLD:
            severity = CRIT
            message = f"ESCALATED: {message} ({len(dq)} warnings in {ESCALATION_WINDOW}s)"
            dq.clear()

    alert = {
        "timestamp": now,
        "severity": severity,
        "vehicle_id": vehicle_id,
        "code": code,
        "message": message,
        "metric": raw_metric,
    }
    payload = json.dumps(alert)

    # Live channel (pub/sub) for the dashboard
    r.publish("alerts:live", payload)
    # Persistent log for replay/history
    r.xadd("alerts:log", {"data": payload}, maxlen=5000, approximate=True)

    icon = {"INFO": "ℹ️ ", "WARNING": "⚠️ ", "CRITICAL": "🚨"}[severity]
    print(f"  {icon} [{severity}] {vehicle_id} {code}: {message}")

# ---------- Rules per vehicle type ----------

def check_rocket(unified):
    vid = unified["vehicle_id"]
    raw = unified["raw"]
    fuel = raw.get("fuel_pct", 100)
    engine = raw.get("engine_health", 100)
    stage = raw.get("stage", "")

    if fuel < 5 and stage not in ("orbital_insertion", "orbital"):
        emit_alert(WARN, vid, "FUEL_CRITICAL", f"Fuel at {fuel:.1f}% during {stage}", fuel)
    if engine < 70:
        emit_alert(WARN, vid, "ENGINE_DEGRADED", f"Engine health {engine:.1f}%", engine)
    if engine < 40:
        emit_alert(CRIT, vid, "ENGINE_FAILURE_IMMINENT", f"Engine health {engine:.1f}%", engine)

def check_satellite(unified):
    vid = unified["vehicle_id"]
    raw = unified["raw"]
    signal = raw.get("signal_strength", 100)

    if signal < 90:
        emit_alert(WARN, vid, "SIGNAL_WEAK", f"Signal strength {signal:.1f}%", signal)
    if signal < 85:
        emit_alert(CRIT, vid, "SIGNAL_LOSS", f"Signal strength {signal:.1f}%", signal)

def check_drone(unified):
    vid = unified["vehicle_id"]
    raw = unified["raw"]
    battery = raw.get("battery_pct", 100)
    status = raw.get("status", "")

    if battery < 25 and status == "active":
        emit_alert(WARN, vid, "BATTERY_LOW", f"Battery at {battery:.1f}%", battery)
    if battery < 10:
        emit_alert(CRIT, vid, "BATTERY_CRITICAL", f"Battery at {battery:.1f}%", battery)
    if status == "landed":
        emit_alert(INFO, vid, "DRONE_LANDED", "Drone returned and landed", None)

DISPATCH = {
    "rocket": check_rocket,
    "satellite": check_satellite,
    "drone": check_drone,
}

def ensure_group():
    try:
        r.xgroup_create(SOURCE_STREAM, GROUP_NAME, id="0", mkstream=True)
        print(f"  Created consumer group on {SOURCE_STREAM}")
    except redis.exceptions.ResponseError as e:
        if "BUSYGROUP" in str(e):
            print(f"  Consumer group already exists on {SOURCE_STREAM}")
        else:
            raise

def run():
    print("🚨 Anomaly detector starting...")
    time.sleep(3)  # wait for ingestor to create the stream
    ensure_group()
    print(f"  Consumer: {CONSUMER_NAME}")
    print(f"  Watching: {SOURCE_STREAM}")

    processed = 0
    last_log = time.time()

    while True:
        try:
            results = r.xreadgroup(GROUP_NAME, CONSUMER_NAME,
                                   {SOURCE_STREAM: ">"}, count=100, block=1000)
            if not results:
                continue

            for stream, messages in results:
                for msg_id, fields in messages:
                    try:
                        unified = json.loads(fields["data"])
                        check_fn = DISPATCH.get(unified["vehicle_type"])
                        if check_fn:
                            check_fn(unified)
                    except Exception as e:
                        print(f"  ! bad message {msg_id}: {e}")
                    finally:
                        r.xack(stream, GROUP_NAME, msg_id)
                        processed += 1

            if time.time() - last_log > 5:
                alert_count = r.xlen("alerts:log")
                print(f"  📊 Checked: {processed} msgs | total alerts logged: {alert_count}")
                last_log = time.time()

        except Exception as e:
            print(f"  ! detector error: {e}")
            time.sleep(1)

if __name__ == "__main__":
    run()