# basic imports to handle random numbers timing json and redis connection
import redis
import json
import time
import math
import os
import random

# get the redis url from the environment or fallback to localhost
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")

# hook into redis so can actually push the data
r = redis.from_url(REDIS_URL)

# set up the main timeline for the flight
# tracks duration altitude targets and speed targets for each phase
FLIGHT_STAGES = [
    {"name": "pre_launch",      "duration": 5,   "alt_rate": 0,    "vel_target": 0},
    {"name": "liftoff",         "duration": 10,  "alt_rate": 50,   "vel_target": 500},
    {"name": "max_q",           "duration": 20,  "alt_rate": 200,  "vel_target": 1500},
    {"name": "stage_1_burn",    "duration": 60,  "alt_rate": 800,  "vel_target": 6000},
    {"name": "stage_separation","duration": 3,   "alt_rate": 600,  "vel_target": 5800},
    {"name": "stage_2_burn",    "duration": 90,  "alt_rate": 1200, "vel_target": 7800},
    {"name": "orbital_insertion","duration": 30, "alt_rate": 100,  "vel_target": 7900},
]

# main loop that handles all the fake data generation
def simulate():
    print("rocket simulator starting...")
    
    # zero out all the starting variables
    altitude = 0
    velocity = 0
    fuel = 100.0
    elapsed = 0
    stage_index = 0
    stage_elapsed = 0

    # keep running while there are stages left in the array
    while stage_index < len(FLIGHT_STAGES):
        
        # pull the info for whatever stage currently in
        stage = FLIGHT_STAGES[stage_index]
        
        # calculate the gap between current speed and target speed
        vel_diff = stage["vel_target"] - velocity
        
        # ease the speed up slowly instead of jumping instantly and add random noise
        velocity += vel_diff * 0.05 + random.uniform(-10, 10)
        
        # lock it so speed cant drop below zero
        velocity = max(0, velocity)

        # push the altitude up based on the rate and throw in some jitter
        altitude += stage["alt_rate"] * 0.5 + random.uniform(-5, 5)
        
        # lock altitude so cant go underground
        altitude = max(0, altitude)

        # burn fuel constantly unless just sitting on the pad or coasting
        if stage["name"] not in ("pre_launch", "stage_separation", "orbital_insertion"):
            fuel -= random.uniform(0.3, 0.6)
            
        # stop fuel at exactly zero
        fuel = max(0, fuel)

        # slowly drop engine health based on how long its been running
        engine_health = 100 - (elapsed * 0.05) + random.uniform(-1, 1)
        
        # clamp it tightly between 0 and 100 percent
        engine_health = max(0, min(100, engine_health))

        # package everything up into a clean json dictionary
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

        # dump the whole payload straight into the redis stream
        r.xadd("rocket:telemetry", {"data": json.dumps(telemetry)})
        print(f"  Stage: {stage['name']:20s} | Alt: {altitude:8.1f} km | Vel: {velocity:7.1f} m/s | Fuel: {fuel:.1f}%")

        # sleep half a sec so it doesnt max out the cpu
        time.sleep(0.5)
        
        # bump up the running timers
        elapsed += 0.5
        stage_elapsed += 0.5

        # check if time is up for this specific stage
        if stage_elapsed >= stage["duration"]:
            # shift to the next stage index
            stage_index += 1
            # reset the local stage timer
            stage_elapsed = 0
            
            if stage_index < len(FLIGHT_STAGES):
                print(f"\nstage transition -> {FLIGHT_STAGES[stage_index]['name']}\n")

    print("orbital insertion complete.")
    
    # flight profile is done so just enter an infinite loop to stay in orbit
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
        
        # keep feeding data to the stream forever
        r.xadd("rocket:telemetry", {"data": json.dumps(telemetry)})
        elapsed += 1
        time.sleep(1)


# basic python entry point block
if __name__ == "__main__":
    # wait a bit so the redis container actually has time to start up first
    time.sleep(2)  
    simulate()