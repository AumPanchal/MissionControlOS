# pull in our standard tools for math random numbers background threading and redis
import redis
import json
import time
import os
import math
import random
import threading

# grab the redis connection url from the environment and decode strings right away
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
r = redis.from_url(REDIS_URL, decode_responses=True)

# define the starting location near kennedy space center where the drones launch from
BASE_LAT = 28.5729
BASE_LON = -80.6490


# builds a lawnmower search pattern for a specific quadrant
def generate_waypoints(quadrant, count=8):
    waypoints = []
    
    # figure out if we need to map north south east or west based on the quadrant number
    lat_sign = 1 if quadrant in (0, 1) else -1
    lon_sign = 1 if quadrant in (1, 2) else -1
    
    # loop through and build the grid spacing the coordinates out evenly
    for i in range(count):
        row, col = i // 2, i % 2
        wp_lat = BASE_LAT + lat_sign * (0.02 + row * 0.005)
        wp_lon = BASE_LON + lon_sign * (0.02 + col * 0.01)
        waypoints.append({"lat": wp_lat, "lon": wp_lon})
        
    return waypoints


# build the array of four drones setting their starting battery location and assigning their waypoints
DRONES = [
    {
        "id": f"DRONE-0{i+1}", 
        "lat": BASE_LAT, 
        "lon": BASE_LON, 
        "battery": 100.0,
        "waypoints": generate_waypoints(i), 
        "current_wp": 0, 
        "status": "active",
        "heading": 0.0, 
        "speed_ms": 15
    }
    for i in range(4)
]


# standard math formula to calculate the actual distance in meters between two gps coordinates on a sphere
def haversine(lat1, lon1, lat2, lon2):
    R = 6371000
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp/2)**2 + math.cos(p1)*math.cos(p2)*math.sin(dl/2)**2
    return 2 * R * math.asin(math.sqrt(a))


# figures out what compass angle the drone needs to point at to reach its target
def bearing(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dl = math.radians(lon2 - lon1)
    x = math.sin(dl) * math.cos(p2)
    y = math.cos(p1)*math.sin(p2) - math.sin(p1)*math.cos(p2)*math.cos(dl)
    return (math.degrees(math.atan2(x, y)) + 360) % 360


# physically moves the drone closer to the target based on its speed
def move_toward(drone, target_lat, target_lon, dt=1.0):
    # check how far we actually are from the target
    dist = haversine(drone["lat"], drone["lon"], target_lat, target_lon)
    
    # if we are within 20 meters just consider it arrived so we dont overshoot forever
    if dist < 20:
        return True
        
    # update the heading so the drone points the right way
    drone["heading"] = bearing(drone["lat"], drone["lon"], target_lat, target_lon)
    
    # calculate what percentage of the distance we can cover in one second and adjust the gps coordinates
    step = drone["speed_ms"] * dt
    f = step / dist
    drone["lat"] += (target_lat - drone["lat"]) * f
    drone["lon"] += (target_lon - drone["lon"]) * f
    
    return False


# this runs in the background constantly listening for drones asking for help
def listen_for_redistributions():
    pubsub = r.pubsub()
    # hook into the coordination channel
    pubsub.subscribe("drones:coordination")
    
    # block and wait for messages to come in
    for msg in pubsub.listen():
        if msg["type"] != "message":
            continue
            
        try:
            event = json.loads(msg["data"])
            
            # if a drone says it needs to dump its waypoints
            if event.get("type") == "redistribute":
                # find all the other drones that are still active and have plenty of battery
                candidates = [d for d in DRONES if d["status"] == "active" and d["battery"] > 50]
                
                if candidates:
                    # pick the drone that has the fewest waypoints left and dump the extra work onto it
                    receiver = min(candidates, key=lambda d: len(d["waypoints"]) - d["current_wp"])
                    receiver["waypoints"].extend(event["waypoints"])
                    print(f"  {receiver['id']} accepted {len(event['waypoints'])} waypoints from {event['from']}")
        except Exception as e:
            print(f"  coordination error: {e}")


# the main loop that runs the whole swarm
def simulate():
    print("drone swarm starting...")
    print(f"  {len(DRONES)} drones deployed for area survey near KSC")
    
    # start the background listening thread so it runs alongside the main loop
    threading.Thread(target=listen_for_redistributions, daemon=True).start()

    # infinite loop for the simulation
    while True:
        # go through every single drone
        for d in DRONES:
            
            # drain the battery faster if it is actively searching and slower if it is just flying home
            if d["status"] == "active":
                d["battery"] -= random.uniform(0.3, 0.6)
            elif d["status"] == "returning":
                d["battery"] -= random.uniform(0.2, 0.4)
                
            # stop the battery at zero so we dont get weird negative numbers
            d["battery"] = max(0, d["battery"])

            # handle the state machine for active drones
            if d["status"] == "active":
                
                # if battery drops below 20 percent it needs to head home right now
                if d["battery"] < 20:
                    # grab all the waypoints it hasnt finished yet
                    remaining = d["waypoints"][d["current_wp"]:]
                    
                    if remaining:
                        # broadcast a message to the rest of the swarm asking someone else to take over the remaining work
                        r.publish("drones:coordination", json.dumps({
                            "type": "redistribute",
                            "from": d["id"],
                            "waypoints": remaining,
                        }))
                        print(f"  {d['id']} low battery ({d['battery']:.1f}%) redistributing {len(remaining)} waypoints")
                        
                    # wipe the unfinished waypoints from this drone and set it to returning
                    d["waypoints"] = d["waypoints"][:d["current_wp"]]
                    d["status"] = "returning"
                    
                # if it finished all its waypoints mark the mission complete
                elif d["current_wp"] >= len(d["waypoints"]):
                    d["status"] = "mission_complete"
                    
                # otherwise grab the current target and fly toward it
                else:
                    target = d["waypoints"][d["current_wp"]]
                    # if it arrived move the index to the next waypoint
                    if move_toward(d, target["lat"], target["lon"]):
                        d["current_wp"] += 1
                        print(f"  {d['id']} reached waypoint {d['current_wp']}/{len(d['waypoints'])}")
                        
            # handle drones that are flying home
            elif d["status"] == "returning":
                # if it reaches the base coordinates mark it as landed and kill the speed
                if move_toward(d, BASE_LAT, BASE_LON):
                    d["status"] = "landed"
                    d["speed_ms"] = 0

            # pack all the current stats into a json dictionary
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
            
            # push the telemetry payload into the redis stream
            r.xadd("drones:telemetry", {"data": json.dumps(telemetry)})

        # print out a quick summary to the console so we can watch it run
        active = sum(1 for d in DRONES if d["status"] == "active")
        summary = " | ".join(f"{d['id'][-2:]}:{d['battery']:.0f}%({d['status'][:4]})" for d in DRONES)
        print(f"  active: {active}/{len(DRONES)} | {summary}")
        
        # pause for a second before the next tick
        time.sleep(1)


# standard python start block
if __name__ == "__main__":
    # wait a bit for redis
    time.sleep(2)
    simulate()