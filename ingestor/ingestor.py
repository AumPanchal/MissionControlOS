import redis
import json
import time
import os
import socket

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
r = redis.from_url(REDIS_URL, decode_responses=True)

CONSUMER_NAME = f"ingestor-{socket.gethostname()}"
GROUP_NAME = "ingestors"

# Source streams and how to normalize each one
SOURCES = {
    "rocket:telemetry": "rocket",
    "satellites:telemetry": "satellite",
    "drones:telemetry": "drone",
}

def ensure_groups():
    """Create consumer group on each source stream if it doesn't exist."""
    for stream in SOURCES:
        try:
            r.xgroup_create(stream, GROUP_NAME, id="0", mkstream=True)
            print(f"  Created consumer group on {stream}")
        except redis.exceptions.ResponseError as e:
            if "BUSYGROUP" in str(e):
                print(f"  Consumer group already exists on {stream}")
            else:
                raise

def normalize(vehicle_type, raw):
    """Convert any vehicle's telemetry into a common schema."""
    base = {
        "vehicle_type": vehicle_type,
        "timestamp": raw.get("timestamp", time.time()),
        "raw": raw,  # keep the original for the dashboard
    }

    if vehicle_type == "rocket":
        base.update({
            "vehicle_id": "ROCKET-01",
            "status": raw.get("stage", "unknown"),
            "altitude_km": raw.get("altitude_km", 0),
            "velocity_ms": raw.get("velocity_ms", 0),
            "health_pct": raw.get("engine_health", 100),
            "fuel_pct": raw.get("fuel_pct", 0),
            "lat": None,  # rocket sim doesn't publish lat/lon
            "lon": None,
        })
    elif vehicle_type == "satellite":
        base.update({
            "vehicle_id": raw.get("name", "UNKNOWN-SAT"),
            "status": raw.get("status", "unknown"),
            "altitude_km": raw.get("altitude_km", 0),
            "velocity_ms": 7800,  # roughly LEO orbital velocity
            "health_pct": raw.get("signal_strength", 100),
            "fuel_pct": None,
            "lat": raw.get("lat"),
            "lon": raw.get("lon"),
        })
    elif vehicle_type == "drone":
        base.update({
            "vehicle_id": raw.get("id", "UNKNOWN-DRONE"),
            "status": raw.get("status", "unknown"),
            "altitude_km": 0.1,  # drones fly low
            "velocity_ms": raw.get("speed_ms", 0),
            "health_pct": raw.get("battery_pct", 100),
            "fuel_pct": raw.get("battery_pct", 100),
            "lat": raw.get("lat"),
            "lon": raw.get("lon"),
        })
    return base

def process_message(stream, msg_id, fields):
    vehicle_type = SOURCES[stream]
    try:
        raw = json.loads(fields["data"])
    except (KeyError, json.JSONDecodeError) as e:
        print(f"  ! bad message on {stream} ({msg_id}): {e}")
        return

    unified = normalize(vehicle_type, raw)
    r.xadd("mission:stream", {"data": json.dumps(unified)}, maxlen=10000, approximate=True)

    # Also keep a per-vehicle "latest state" hash for fast lookups
    state_key = f"state:{unified['vehicle_id']}"
    r.hset(state_key, mapping={
        "vehicle_type": unified["vehicle_type"],
        "status": str(unified["status"]),
        "altitude_km": str(unified["altitude_km"]),
        "velocity_ms": str(unified["velocity_ms"]),
        "health_pct": str(unified["health_pct"]),
        "lat": str(unified["lat"]) if unified["lat"] is not None else "",
        "lon": str(unified["lon"]) if unified["lon"] is not None else "",
        "timestamp": str(unified["timestamp"]),
    })

def run():
    print("🔗 Ingestor starting...")
    time.sleep(2)  # wait for Redis
    ensure_groups()
    print(f"  Consumer: {CONSUMER_NAME}")
    print(f"  Reading from: {list(SOURCES.keys())}")

    streams = {s: ">" for s in SOURCES}
    processed = 0
    last_log = time.time()

    while True:
        try:
            # Block up to 1s waiting for messages on any source stream
            results = r.xreadgroup(GROUP_NAME, CONSUMER_NAME, streams, count=50, block=1000)
            if not results:
                continue

            for stream, messages in results:
                for msg_id, fields in messages:
                    process_message(stream, msg_id, fields)
                    r.xack(stream, GROUP_NAME, msg_id)
                    processed += 1

            if time.time() - last_log > 2:
                mission_len = r.xlen("mission:stream")
                print(f"  📡 Ingested: {processed} msgs | mission:stream length: {mission_len}")
                last_log = time.time()

        except Exception as e:
            print(f"  ! ingestor error: {e}")
            time.sleep(1)

if __name__ == "__main__":
    run()