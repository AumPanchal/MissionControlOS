import redis
import json
import time
import os
import asyncio
from fastapi import FastAPI
from fastapi.responses import StreamingResponse, FileResponse
from fastapi.staticfiles import StaticFiles

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
r = redis.from_url(REDIS_URL, decode_responses=True)

app = FastAPI(title="Mission Control OS")


@app.get("/")
async def root():
    return FileResponse("static/index.html")


# ---------- Snapshot endpoints (initial page load) ----------

@app.get("/api/state")
async def get_state():
    """Return the latest known state of every tracked vehicle."""
    keys = r.keys("state:*")
    vehicles = []
    for key in keys:
        data = r.hgetall(key)
        if not data:
            continue
        # Convert numeric fields
        for f in ("altitude_km", "velocity_ms", "health_pct", "lat", "lon", "timestamp"):
            if data.get(f) and data[f] != "":
                try:
                    data[f] = float(data[f])
                except ValueError:
                    pass
        data["id"] = key.replace("state:", "")
        vehicles.append(data)
    return {"vehicles": vehicles, "count": len(vehicles)}


@app.get("/api/alerts/recent")
async def recent_alerts(limit: int = 50):
    """Return the most recent N alerts from the log."""
    try:
        entries = r.xrevrange("alerts:log", count=limit)
    except Exception:
        return {"alerts": []}
    alerts = []
    for msg_id, fields in entries:
        try:
            alerts.append(json.loads(fields["data"]))
        except Exception:
            pass
    return {"alerts": alerts}

@app.get("/api/mission/range")
async def mission_range(start: float = 0, end: float = 0, limit: int = 5000):
    """
    Return mission stream entries between two unix timestamps (in seconds).
    Used by the replay scrubber to fetch a window of history.
    """
    # Redis Stream IDs are millisecond-based: '<ms>-<seq>'
    start_id = f"{int(start * 1000)}" if start > 0 else "-"
    end_id = f"{int(end * 1000)}" if end > 0 else "+"
    try:
        entries = r.xrange("mission:stream", min=start_id, max=end_id, count=limit)
    except Exception as e:
        return {"error": str(e), "entries": []}
    out = []
    for msg_id, fields in entries:
        try:
            out.append(json.loads(fields["data"]))
        except Exception:
            pass
    return {"entries": out, "count": len(out)}


@app.get("/api/mission/bounds")
async def mission_bounds():
    """Return the timestamp of the first and last entries in mission:stream."""
    first = r.xrange("mission:stream", count=1)
    last = r.xrevrange("mission:stream", count=1)
    if not first or not last:
        return {"start": None, "end": None}
    try:
        first_ts = json.loads(first[0][1]["data"])["timestamp"]
        last_ts = json.loads(last[0][1]["data"])["timestamp"]
    except Exception:
        return {"start": None, "end": None}
    return {"start": first_ts, "end": last_ts}

@app.get("/api/mission/stats")
async def mission_stats():
    """High-level mission counters."""
    return {
        "rocket_messages": r.xlen("rocket:telemetry"),
        "satellite_messages": r.xlen("satellites:telemetry"),
        "drone_messages": r.xlen("drones:telemetry"),
        "unified_messages": r.xlen("mission:stream"),
        "total_alerts": r.xlen("alerts:log"),
    }


# ---------- Server-Sent Event streams (live push) ----------

async def telemetry_event_stream():
    """
    Tail the unified mission:stream and push each new entry to the browser.
    Uses the SSE 'data: {...}\n\n' format.
    """
    last_id = "$"  # only new messages from now
    while True:
        try:
            results = await asyncio.to_thread(r.xread, {"mission:stream": last_id}, count=20, block=2000)
            if not results:
                # Send a keep-alive so the connection stays open
                yield ": keepalive\n\n"
                continue
            for stream, messages in results:
                for msg_id, fields in messages:
                    last_id = msg_id
                    try:
                        unified = json.loads(fields["data"])
                        yield f"data: {json.dumps(unified)}\n\n"
                    except Exception:
                        pass
        except Exception as e:
            yield f"data: {json.dumps({'error': str(e)})}\n\n"
            await asyncio.sleep(1)


async def alerts_event_stream():
    """Subscribe to live alerts via Redis pub/sub and push to browser."""
    pubsub = r.pubsub()
    pubsub.subscribe("alerts:live")
    try:
        while True:
            msg = await asyncio.to_thread(pubsub.get_message, ignore_subscribe_messages=True, timeout=2.0)
            if msg is None:
                yield ": keepalive\n\n"
                await asyncio.sleep(0.1)
                continue
            yield f"data: {msg['data']}\n\n"
    finally:
        pubsub.close()


@app.get("/api/stream/telemetry")
async def stream_telemetry():
    return StreamingResponse(
        telemetry_event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.get("/api/stream/alerts")
async def stream_alerts():
    return StreamingResponse(
        alerts_event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# Mount static directory for index.html, CSS, etc.
app.mount("/static", StaticFiles(directory="static"), name="static")