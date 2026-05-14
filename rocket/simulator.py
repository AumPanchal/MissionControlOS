import redis
import json
import time
import math
import os
import random

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
r = redis.from_url(REDIS_URL)

# Rocket flight profile
FLIGHT_STAGES = [
    {"name": "pre_launch",      "duration": 5,   "alt_rate": 0,    "vel_target": 0},
    {"name": "liftoff",         "duration": 10,  "alt_rate": 50,   "vel_target": 500},
    {"name": "max_q",           "duration": 20,  "alt_rate": 200,  "vel_target": 1500},
    {"name": "stage_1_burn",    "duration": 60,  "alt_rate": 800,  "vel_target": 6000},
    {"name": "stage_separation","duration": 3,   "alt_rate": 600,  "vel_target": 5800},
    {"name": "stage_2_burn",    "duration": 90,  "alt_rate": 1200, "vel_target": 7800},
    {"name": "orbital_insertion","duration": 30, "alt_rate": 100,  "vel_target": 7900},
]

def simulate():
    print("🚀 Rocket simulator starting...")
    altitude = 0
    velocity = 0
    fuel = 100.0
    elapsed = 0
    stage_index = 0
    stage_elapsed = 0

    while stage_index < len(FLIGHT_STAGES):
        stage = FLIGHT_STAGES[stage_index]
        
        # Smooth velocity toward target
        vel_diff = stage["vel_target"] - velocity
        velocity += vel_diff * 0.05 + random.uniform(-10, 10)
        velocity = max(0, velocity)

        # Altitude
        altitude += stage["alt_rate"] * 0.5 + random.uniform(-5, 5)
        altitude = max(0, altitude)

        # Fuel burn
        if stage["name"] not in ("pre_launch", "stage_separation", "orbital_insertion"):
            fuel -= random.uniform(0.3, 0.6)
        fuel = max(0, fuel)

        # Engine health (slight random degradation)
        engine_health = 100 - (elapsed * 0.05) + random.uniform(-1, 1)
        engine_health = max(0, min(100, engine_health))

        telemetry = {
            "timestamp": time.time(),
            "stage": stage["name"],
            "altitude_km": round(altitude, 2),
            "velocity_ms": round(velocity, 2),
            "acceleration_ms2": round(stage["alt_rate"] * 0.1 + random.uniform(-2, 2), 2),
            "fuel_pct": round(fuel, 2),
            "engine_health": round(engine_health, 2),
            "elapsed_s": elapsed,
        }

        r.xadd("rocket:telemetry", {"data": json.dumps(telemetry)})
        print(f"  Stage: {stage['name']:20s} | Alt: {altitude:8.1f} km | Vel: {velocity:7.1f} m/s | Fuel: {fuel:.1f}%")

        time.sleep(0.5)
        elapsed += 0.5
        stage_elapsed += 0.5

        if stage_elapsed >= stage["duration"]:
            stage_index += 1
            stage_elapsed = 0
            if stage_index < len(FLIGHT_STAGES):
                print(f"\n🔥 Stage transition → {FLIGHT_STAGES[stage_index]['name']}\n")

    print("✅ Orbital insertion complete.")
    # Keep publishing orbital telemetry forever
    while True:
        telemetry = {
            "timestamp": time.time(),
            "stage": "orbital",
            "altitude_km": round(altitude + random.uniform(-2, 2), 2),
            "velocity_ms": round(7900 + random.uniform(-50, 50), 2),
            "acceleration_ms2": 0,
            "fuel_pct": round(fuel, 2),
            "engine_health": round(engine_health, 2),
            "elapsed_s": elapsed,
        }
        r.xadd("rocket:telemetry", {"data": json.dumps(telemetry)})
        elapsed += 1
        time.sleep(1)

if __name__ == "__main__":
    time.sleep(2)  # wait for Redis to be ready
    simulate()