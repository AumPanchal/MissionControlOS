# bring in the standard tools for data parsing timing and networking plus redis
import redis
import json
import time
import os
import socket

# grab the redis connection string from the environment or use localhost
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")

# connect to redis and decode everything to strings so we dont fight bytes later
r = redis.from_url(REDIS_URL, decode_responses=True)

# set up consumer group info using the hostname so we can run multiple workers if we want
CONSUMER_NAME = f"ingestor-{socket.gethostname()}"
GROUP_NAME = "ingestors"

# map out the raw incoming streams to the clean vehicle types we want to use
SOURCES = {
    "rocket:telemetry": "rocket",
    "satellites:telemetry": "satellite",
    "drones:telemetry": "drone",
}

# this makes sure the consumer groups actually exist in redis before we try to read from them
def ensure_groups():
    # go through every stream we mapped above
    for stream in SOURCES:
        try:
            # try to create the group and tell it to make the stream if it doesnt exist yet
            r.xgroup_create(stream, GROUP_NAME, id="0", mkstream=True)
            print(f"  created consumer group on {stream}")
        except redis.exceptions.ResponseError as e:
            # if the group is already there just ignore the error and move on
            if "BUSYGROUP" in str(e):
                print(f"  consumer group already exists on {stream}")
            else:
                raise

# this takes the messy raw data from different vehicles and forces it into one standard format
def normalize(vehicle_type, raw):
    # setup the base fields that every single vehicle will share
    base = {
        "vehicle_type": vehicle_type,
        "timestamp": raw.get("timestamp", time.time()),
        "raw": raw,
    }

    # map the specific rocket fields to our standard names
    if vehicle_type == "rocket":
        base.update({
            "vehicle_id": "ROCKET-01",
            "status": raw.get("stage", "unknown"),
            "altitude_km": raw.get("altitude_km", 0),
            "velocity_ms": raw.get("velocity_ms", 0),
            "health_pct": raw.get("engine_health", 100),
            "fuel_pct": raw.get("fuel_pct", 0),
            "lat": None,
            "lon": None,
        })
    # map the satellite fields
    elif vehicle_type == "satellite":
        base.update({
            "vehicle_id": raw.get("name", "UNKNOWN-SAT"),
            "status": raw.get("status", "unknown"),
            "altitude_km": raw.get("altitude_km", 0),
            "velocity_ms": 7800,
            "health_pct": raw.get("signal_strength", 100),
            "fuel_pct": None,
            "lat": raw.get("lat"),
            "lon": raw.get("lon"),
        })
    # map the drone fields
    elif vehicle_type == "drone":
        base.update({
            "vehicle_id": raw.get("id", "UNKNOWN-DRONE"),
            "status": raw.get("status", "unknown"),
            "altitude_km": 0.1,
            "velocity_ms": raw.get("speed_ms", 0),
            "health_pct": raw.get("battery_pct", 100),
            "fuel_pct": raw.get("battery_pct", 100),
            "lat": raw.get("lat"),
            "lon": raw.get("lon"),
        })
    return base

# handles exactly one message pulled from a stream
def process_message(stream, msg_id, fields):
    # figure out what type of vehicle this is based on the stream name
    vehicle_type = SOURCES[stream]
    
    try:
        # crack open the json payload
        raw = json.loads(fields["data"])
    except (KeyError, json.JSONDecodeError) as e:
        # skip it if the data is corrupted
        print(f"  bad message on {stream} ({msg_id}): {e}")
        return

    # run it through the normalizer to get clean data
    unified = normalize(vehicle_type, raw)
    
    # push the clean data into the master mission stream
    # keeping maxlen at 100000 so we have plenty of history for the replay scrubber
    r.xadd("mission:stream", {"data": json.dumps(unified)}, maxlen=100000, approximate=True)

    # create a quick lookup key for just this specific vehicle
    state_key = f"state:{unified['vehicle_id']}"
    
    # overwrite the hash in redis so the dashboard can instantly load current positions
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

# main worker loop that constantly checks for new data
def run():
    print("ingestor starting...")
    
    # give redis a couple seconds to boot first
    time.sleep(2)
    
    # make sure our consumer groups are ready to go
    ensure_groups()
    print(f"  consumer: {CONSUMER_NAME}")
    print(f"  reading from: {list(SOURCES.keys())}")

    # the greater than sign means only read messages that havent been delivered to anyone else yet
    streams = {s: ">" for s in SOURCES}
    processed = 0
    last_log = time.time()

    # loop forever
    while True:
        try:
            # check all source streams at once and wait up to 1 second for new data
            results = r.xreadgroup(GROUP_NAME, CONSUMER_NAME, streams, count=50, block=1000)
            
            # just loop back around if nothing came in
            if not results:
                continue

            # dig through the results
            for stream, messages in results:
                for msg_id, fields in messages:
                    # hand off the message to get cleaned and saved
                    process_message(stream, msg_id, fields)
                    
                    # tell redis we successfully handled this message so it doesnt send it again
                    r.xack(stream, GROUP_NAME, msg_id)
                    processed += 1

            # spit out a log every 2 seconds so we know its still alive and working
            if time.time() - last_log > 2:
                mission_len = r.xlen("mission:stream")
                print(f"  ingested: {processed} msgs | mission stream length: {mission_len}")
                last_log = time.time()

        except Exception as e:
            # catch any random errors so the whole container doesnt crash
            print(f"  ingestor error: {e}")
            time.sleep(1)

# standard python entry
if __name__ == "__main__":
    run()