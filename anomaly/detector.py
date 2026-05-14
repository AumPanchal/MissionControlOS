# grab standard modules for networking queues time and redis
import redis
import json
import time
import os
import socket
from collections import deque

# pull the redis url from environment or default to local
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
# connect and decode right away
r = redis.from_url(REDIS_URL, decode_responses=True)

# name this specific worker using the hostname so we can run multiple
CONSUMER_NAME = f"anomaly-{socket.gethostname()}"
GROUP_NAME = "anomaly-detectors"
# the main stream coming from the ingestor that we need to watch
SOURCE_STREAM = "mission:stream"

# set up our basic severity levels
INFO, WARN, CRIT = "INFO", "WARNING", "CRITICAL"

# dictionary to remember recent warnings for each vehicle so we can escalate them
recent_warnings = {}
# how long to remember a warning in seconds
ESCALATION_WINDOW = 30
# how many warnings it takes to trigger a critical alert
ESCALATION_THRESHOLD = 3

# dictionary to track when we last fired an alert so we dont spam the ui
last_alert_time = {}
# lock out duplicate alerts for 10 seconds
ALERT_COOLDOWN = 10


# this handles actually sending the alert out to the system
def emit_alert(severity, vehicle_id, code, message, raw_metric=None):
    # build a unique key for this specific vehicle and alert type
    key = f"{vehicle_id}:{code}"
    now = time.time()
    
    # check if we already fired this exact alert in the last 10 seconds and drop it if we did
    if key in last_alert_time and now - last_alert_time[key] < ALERT_COOLDOWN:
        return
        
    # update the last fired time
    last_alert_time[key] = now

    # if this is a warning we need to track it to see if it becomes critical
    if severity == WARN:
        # grab the queue of warnings for this vehicle or make a new one
        dq = recent_warnings.setdefault(vehicle_id, deque())
        dq.append(now)
        
        # clear out any warnings that are older than our 30 second window
        while dq and now - dq[0] > ESCALATION_WINDOW:
            dq.popleft()
            
        # if they hit the threshold flip the severity to critical and update the message
        if len(dq) >= ESCALATION_THRESHOLD:
            severity = CRIT
            message = f"ESCALATED: {message} ({len(dq)} warnings in {ESCALATION_WINDOW}s)"
            dq.clear()

    # pack the alert data into a dictionary
    alert = {
        "timestamp": now,
        "severity": severity,
        "vehicle_id": vehicle_id,
        "code": code,
        "message": message,
        "metric": raw_metric,
    }
    payload = json.dumps(alert)

    # blast it to the live pubsub channel so the dashboard sees it instantly
    r.publish("alerts:live", payload)
    
    # also save it to a persistent stream so we have history for the replay scrubber
    r.xadd("alerts:log", {"data": payload}, maxlen=5000, approximate=True)

    # print to console without emojis so logs look clean
    tag = {"INFO": "INFO", "WARNING": "WARN", "CRITICAL": "CRIT"}[severity]
    print(f"  [{tag}] {vehicle_id} {code}: {message}")


# checks specifically for rocket problems
def check_rocket(unified):
    vid = unified["vehicle_id"]
    raw = unified["raw"]
    # grab fuel and engine stats default to 100 if missing
    fuel = raw.get("fuel_pct", 100)
    engine = raw.get("engine_health", 100)
    stage = raw.get("stage", "")

    # warn if fuel is low unless we are already safely in orbit
    if fuel < 5 and stage not in ("orbital_insertion", "orbital"):
        emit_alert(WARN, vid, "FUEL_CRITICAL", f"Fuel at {fuel:.1f}% during {stage}", fuel)
        
    # check engine degradation levels
    if engine < 70:
        emit_alert(WARN, vid, "ENGINE_DEGRADED", f"Engine health {engine:.1f}%", engine)
    if engine < 40:
        emit_alert(CRIT, vid, "ENGINE_FAILURE_IMMINENT", f"Engine health {engine:.1f}%", engine)


# checks specifically for satellite problems
def check_satellite(unified):
    vid = unified["vehicle_id"]
    raw = unified["raw"]
    signal = raw.get("signal_strength", 100)

    # alert if the signal drops below acceptable levels
    if signal < 90:
        emit_alert(WARN, vid, "SIGNAL_WEAK", f"Signal strength {signal:.1f}%", signal)
    if signal < 85:
        emit_alert(CRIT, vid, "SIGNAL_LOSS", f"Signal strength {signal:.1f}%", signal)


# checks specifically for drone problems
def check_drone(unified):
    vid = unified["vehicle_id"]
    raw = unified["raw"]
    battery = raw.get("battery_pct", 100)
    status = raw.get("status", "")

    # warn if battery is low while still flying
    if battery < 25 and status == "active":
        emit_alert(WARN, vid, "BATTERY_LOW", f"Battery at {battery:.1f}%", battery)
        
    # critical if it drops dangerously low
    if battery < 10:
        emit_alert(CRIT, vid, "BATTERY_CRITICAL", f"Battery at {battery:.1f}%", battery)
        
    # just an info log when they land safely
    if status == "landed":
        emit_alert(INFO, vid, "DRONE_LANDED", "Drone returned and landed", None)


# lookup table to route the data to the right function based on vehicle type
DISPATCH = {
    "rocket": check_rocket,
    "satellite": check_satellite,
    "drone": check_drone,
}


# makes sure the consumer group exists before we try to read from it
def ensure_group():
    try:
        r.xgroup_create(SOURCE_STREAM, GROUP_NAME, id="0", mkstream=True)
        print(f"  created consumer group on {SOURCE_STREAM}")
    except redis.exceptions.ResponseError as e:
        # ignore if it already exists
        if "BUSYGROUP" in str(e):
            print(f"  consumer group already exists on {SOURCE_STREAM}")
        else:
            raise


# main loop that actively watches the stream for new data
def run():
    print("anomaly detector starting...")
    
    # give the ingestor a head start to create the stream first
    time.sleep(3)
    ensure_group()
    
    print(f"  consumer: {CONSUMER_NAME}")
    print(f"  watching: {SOURCE_STREAM}")

    processed = 0
    last_log = time.time()

    # infinite loop checking for new messages
    while True:
        try:
            # wait up to 1 second for new data from the mission stream
            results = r.xreadgroup(GROUP_NAME, CONSUMER_NAME,
                                   {SOURCE_STREAM: ">"}, count=100, block=1000)
                                   
            # skip to the next loop if nothing came in
            if not results:
                continue

            # go through the batch of messages
            for stream, messages in results:
                for msg_id, fields in messages:
                    try:
                        # unpack the json
                        unified = json.loads(fields["data"])
                        # figure out which check function to run using the dispatch dictionary
                        check_fn = DISPATCH.get(unified["vehicle_type"])
                        
                        # run the check if we have a matching function
                        if check_fn:
                            check_fn(unified)
                    except Exception as e:
                        print(f"  bad message {msg_id}: {e}")
                    finally:
                        # tell redis we handled this message no matter what happened
                        r.xack(stream, GROUP_NAME, msg_id)
                        processed += 1

            # print a heartbeat log every 5 seconds so we know its running
            if time.time() - last_log > 5:
                alert_count = r.xlen("alerts:log")
                print(f"  checked: {processed} msgs | total alerts logged: {alert_count}")
                last_log = time.time()

        except Exception as e:
            # catch global errors so it doesnt die completely
            print(f"  detector error: {e}")
            time.sleep(1)


# standard python start
if __name__ == "__main__":
    run()