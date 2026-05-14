import redis
import json
import time
import os
import math
import random
import threading

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
r = redis.from_url(REDIS_URL, decode_responses=True)

# Survey area near Kennedy Space Center
BASE_LAT = 28.5729
BASE_LON = -80.6490

def generate_waypoints(quadrant, count=8):
    """Lawnmower pattern for a quadrant of the survey area."""
    waypoints = []
    lat_sign = 1 if quadrant in (0, 1) else -1
    lon_sign = 1 if quadrant in (1, 2) else -1
    for i in range(count):
        row, col = i // 2, i % 2
        wp_lat = BASE_LAT + lat_sign * (0.02 + row * 0.005)
        wp_lon = BASE_LON + lon_sign * (0.02 + col * 0.01)
        waypoints.append({"lat": wp_lat, "lon": wp_lon})
    return waypoints

DRONES = [
    {"id": f"DRONE-0{i+1}", "lat": BASE_LAT, "lon": BASE_LON, "battery": 100.0,
     "waypoints": generate_waypoints(i), "current_wp": 0, "status": "active",
     "heading": 0.0, "speed_ms": 15}
    for i in range(4)
]

def haversine(lat1, lon1, lat2, lon2):
    R = 6371000
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp/2)**2 + math.cos(p1)*math.cos(p2)*math.sin(dl/2)**2
    return 2 * R * math.asin(math.sqrt(a))

def bearing(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dl = math.radians(lon2 - lon1)
    x = math.sin(dl) * math.cos(p2)
    y = math.cos(p1)*math.sin(p2) - math.sin(p1)*math.cos(p2)*math.cos(dl)
    return (math.degrees(math.atan2(x, y)) + 360) % 360

def move_toward(drone, target_lat, target_lon, dt=1.0):
    dist = haversine(drone["lat"], drone["lon"], target_lat, target_lon)
    if dist < 20:
        return True  # arrived
    drone["heading"] = bearing(drone["lat"], drone["lon"], target_lat, target_lon)
    step = drone["speed_ms"] * dt
    f = step / dist
    drone["lat"] += (target_lat - drone["lat"]) * f
    drone["lon"] += (target_lon - drone["lon"]) * f
    return False

def listen_for_redistributions():
    """Background thread: drones can offload waypoints via pub/sub."""
    pubsub = r.pubsub()
    pubsub.subscribe("drones:coordination")
    for msg in pubsub.listen():
        if msg["type"] != "message":
            continue
        try:
            event = json.loads(msg["data"])
            if event.get("type") == "redistribute":
                candidates = [d for d in DRONES if d["status"] == "active" and d["battery"] > 50]
                if candidates:
                    receiver = min(candidates, key=lambda d: len(d["waypoints"]) - d["current_wp"])
                    receiver["waypoints"].extend(event["waypoints"])
                    print(f"  🔄 {receiver['id']} accepted {len(event['waypoints'])} waypoints from {event['from']}")
        except Exception as e:
            print(f"  ! coordination error: {e}")

def simulate():
    print("🛸 Drone swarm starting...")
    print(f"  {len(DRONES)} drones deployed for area survey near KSC")
    threading.Thread(target=listen_for_redistributions, daemon=True).start()

    while True:
        for d in DRONES:
            # Battery drain
            if d["status"] == "active":
                d["battery"] -= random.uniform(0.3, 0.6)
            elif d["status"] == "returning":
                d["battery"] -= random.uniform(0.2, 0.4)
            d["battery"] = max(0, d["battery"])

            # State machine
            if d["status"] == "active":
                if d["battery"] < 20:
                    # Offload remaining waypoints to the swarm
                    remaining = d["waypoints"][d["current_wp"]:]
                    if remaining:
                        r.publish("drones:coordination", json.dumps({
                            "type": "redistribute",
                            "from": d["id"],
                            "waypoints": remaining,
                        }))
                        print(f"  ⚠️  {d['id']} low battery ({d['battery']:.1f}%) — redistributing {len(remaining)} waypoints")
                    d["waypoints"] = d["waypoints"][:d["current_wp"]]
                    d["status"] = "returning"
                elif d["current_wp"] >= len(d["waypoints"]):
                    d["status"] = "mission_complete"
                else:
                    target = d["waypoints"][d["current_wp"]]
                    if move_toward(d, target["lat"], target["lon"]):
                        d["current_wp"] += 1
                        print(f"  ✓ {d['id']} reached waypoint {d['current_wp']}/{len(d['waypoints'])}")
            elif d["status"] == "returning":
                if move_toward(d, BASE_LAT, BASE_LON):
                    d["status"] = "landed"
                    d["speed_ms"] = 0

            telemetry = {
                "timestamp": time.time(),
                "id": d["id"],
                "lat": round(d["lat"], 6),
                "lon": round(d["lon"], 6),
                "battery_pct": round(d["battery"], 2),
                "heading": round(d["heading"], 1),
                "speed_ms": d["speed_ms"] if d["status"] in ("active", "returning") else 0,
                "status": d["status"],
                "waypoint": f"{d['current_wp']}/{len(d['waypoints'])}",
            }
            r.xadd("drones:telemetry", {"data": json.dumps(telemetry)})

        active = sum(1 for d in DRONES if d["status"] == "active")
        summary = " | ".join(f"{d['id'][-2:]}:{d['battery']:.0f}%({d['status'][:4]})" for d in DRONES)
        print(f"  Active: {active}/{len(DRONES)} | {summary}")
        time.sleep(1)

if __name__ == "__main__":
    time.sleep(2)
    simulate()