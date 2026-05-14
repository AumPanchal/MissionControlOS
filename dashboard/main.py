# bring in all the tools need redis for the database json for parsing time and os for setup
# using fastapi cause its fast and easy to set up the api endpoints
import redis
import json
import time
import os
import asyncio
from fastapi import FastAPI
from fastapi.responses import StreamingResponse, FileResponse
from fastapi.staticfiles import StaticFiles

# grab the redis url from the environment so it can run anywhere
# otherwise just default to local port 6379
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")

# set up the connection and decode responses right away so dont have to deal with bytes later
r = redis.from_url(REDIS_URL, decode_responses=True)

# fire up the main app instance
app = FastAPI(title="Mission Control OS")


# base route just dumps the main html file to the browser
@app.get("/")
async def root():
    return FileResponse("static/index.html")


# this pulls the exact state of every vehicle right now so the map loads instantly
@app.get("/api/state")
async def get_state():
    # find all keys starting with state
    keys = r.keys("state:*")
    vehicles = []
    
    for key in keys:
        # grab the actual data dictionary for this key
        data = r.hgetall(key)
        
        # skip if its empty
        if not data:
            continue
            
        # redis stores everything as strings so loop through the number fields and cast them back to floats
        for f in ("altitude_km", "velocity_ms", "health_pct", "lat", "lon", "timestamp"):
            if data.get(f) and data[f] != "":
                try:
                    data[f] = float(data[f])
                except ValueError:
                    pass
                    
        # strip out the state prefix to just get the clean id
        data["id"] = key.replace("state:", "")
        vehicles.append(data)
        
    # return the full list and the total count
    return {"vehicles": vehicles, "count": len(vehicles)}


# grabs the latest alerts for the ui sidebar history
@app.get("/api/alerts/recent")
async def recent_alerts(limit: int = 50):
    try:
        # read the stream backwards to get the most recent stuff first based on the limit
        entries = r.xrevrange("alerts:log", count=limit)
    except Exception:
        return {"alerts": []}
        
    alerts = []
    
    # go through the entries and parse the json data out
    for msg_id, fields in entries:
        try:
            alerts.append(json.loads(fields["data"]))
        except Exception:
            pass
            
    return {"alerts": alerts}


# core part for the replay scrubber gets a specific chunk of time from the stream
@app.get("/api/mission/range")
async def mission_range(start: float = 0, end: float = 0, limit: int = 5000):
    # convert timestamps to milliseconds because thats how redis stream ids work
    start_id = f"{int(start * 1000)}" if start > 0 else "-"
    end_id = f"{int(end * 1000)}" if end > 0 else "+"
    
    try:
        # pull the exact window of data requested
        entries = r.xrange("mission:stream", min=start_id, max=end_id, count=limit)
    except Exception as e:
        return {"error": str(e), "entries": []}
        
    out = []
    
    # parse it all back into standard json objects
    for msg_id, fields in entries:
        try:
            out.append(json.loads(fields["data"]))
        except Exception:
            pass
            
    return {"entries": out, "count": len(out)}


# checks how much total history is actually sitting in the database
@app.get("/api/mission/bounds")
async def mission_bounds():
    # get the oldest message
    first = r.xrange("mission:stream", count=1)
    # get the newest message
    last = r.xrevrange("mission:stream", count=1)
    
    if not first or not last:
        return {"start": None, "end": None}
        
    try:
        # extract the raw timestamps from both ends to set the boundaries
        first_ts = json.loads(first[0][1]["data"])["timestamp"]
        last_ts = json.loads(last[0][1]["data"])["timestamp"]
    except Exception:
        return {"start": None, "end": None}
        
    return {"start": first_ts, "end": last_ts}


# simple counters for the header dashboard stats
@app.get("/api/mission/stats")
async def mission_stats():
    # count the length of each stream and return it
    return {
        "rocket_messages": r.xlen("rocket:telemetry"),
        "satellite_messages": r.xlen("satellites:telemetry"),
        "drone_messages": r.xlen("drones:telemetry"),
        "unified_messages": r.xlen("mission:stream"),
        "total_alerts": r.xlen("alerts:log"),
    }


# pushes live data directly to the browser constantly
async def telemetry_event_stream():
    # dollar sign means only read new messages that show up after connecting
    last_id = "$"
    
    while True:
        try:
            # wait up to 2 seconds for new data on the stream without blocking the whole server
            results = await asyncio.to_thread(r.xread, {"mission:stream": last_id}, count=20, block=2000)
            
            if not results:
                # send a blank ping so the browser knows the connection is still alive
                yield ": keepalive\n\n"
                continue
                
            # go through whatever came in
            for stream, messages in results:
                for msg_id, fields in messages:
                    # track the last id so dont read it again
                    last_id = msg_id
                    try:
                        unified = json.loads(fields["data"])
                        # format it for server sent events
                        yield f"data: {json.dumps(unified)}\n\n"
                    except Exception:
                        pass
        except Exception as e:
            yield f"data: {json.dumps({'error': str(e)})}\n\n"
            await asyncio.sleep(1)


# does the exact same thing but for the live critical alerts channel
async def alerts_event_stream():
    pubsub = r.pubsub()
    # subscribe right to the live alerts pubsub topic
    pubsub.subscribe("alerts:live")
    
    try:
        while True:
            # check for messages briefly then move on
            msg = await asyncio.to_thread(pubsub.get_message, ignore_subscribe_messages=True, timeout=2.0)
            
            if msg is None:
                # keepalive ping
                yield ": keepalive\n\n"
                await asyncio.sleep(0.1)
                continue
                
            # blast it to the ui
            yield f"data: {msg['data']}\n\n"
    finally:
        pubsub.close()


# setup the actual endpoint for the telemetry stream
@app.get("/api/stream/telemetry")
async def stream_telemetry():
    return StreamingResponse(
        telemetry_event_stream(),
        media_type="text/event-stream",
        # force headers so proxies dont buffer the data
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# setup the endpoint for the alerts stream
@app.get("/api/stream/alerts")
async def stream_alerts():
    return StreamingResponse(
        alerts_event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# map the static folder so the browser can find the html file
app.mount("/static", StaticFiles(directory="static"), name="static")