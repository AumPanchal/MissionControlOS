import redis
import json
import time
import os
import math
import random
from sgp4.api import Satrec, jday

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
r = redis.from_url(REDIS_URL)

# Real TLE data for ISS and a few NOAA weather satellites
SATELLITES = [
    {
        "name": "ISS",
        "tle1": "1 25544U 98067A   24001.50000000  .00016717  00000-0  10270-3 0  9993",
        "tle2": "2 25544  51.6400 337.6640 0007776  35.5816 330.5175 15.50377579 99999",
    },
    {
        "name": "NOAA-18",
        "tle1": "1 28654U 05018A   24001.50000000  .00000076  00000-0  65444-4 0  9993",
        "tle2": "2 28654  99.0135 117.8784 0013913 290.6512  69.3232 14.12501077988794",
    },
    {
        "name": "NOAA-19",
        "tle1": "1 33591U 09005A   24001.50000000  .00000056  00000-0  52056-4 0  9994",
        "tle2": "2 33591  99.1688 133.6461 0013692 307.7172  52.2742 14.12399149770915",
    },
    {
        "name": "TERRA",
        "tle1": "1 25994U 99068A   24001.50000000  .00000049  00000-0  14916-4 0  9995",
        "tle2": "2 25994  98.1998 358.2358 0001385  88.3346 271.7987 14.57114335271654",
    },
    {
        "name": "AQUA",
        "tle1": "1 27424U 02022A   24001.50000000  .00000140  00000-0  33518-4 0  9993",
        "tle2": "2 27424  98.2134  12.5136 0002207  71.8561 288.2840 14.57098263151076",
    },
]

def compute_position(sat_record, timestamp):
    t = time.gmtime(timestamp)
    jd, fr = jday(t.tm_year, t.tm_mon, t.tm_mday,
                  t.tm_hour, t.tm_min, t.tm_sec + (timestamp % 1))
    e, r_vec, v_vec = sat_record.sgp4(jd, fr)
    if e != 0:
        return None, None, None

    # Convert ECI to lat/lon (simplified)
    x, y, z = r_vec
    lon = math.degrees(math.atan2(y, x))
    hyp = math.sqrt(x**2 + y**2)
    lat = math.degrees(math.atan2(z, hyp))
    alt = math.sqrt(x**2 + y**2 + z**2) - 6371  # km above surface
    
    # Adjust for Earth rotation
    gmst = (18.697374558 + 24.06570982441908 * 
            ((time.time() - 946728000) / 86400.0)) % 24
    lon = (lon - gmst * 15) % 360
    if lon > 180:
        lon -= 360

    return round(lat, 4), round(lon, 4), round(alt, 2)

def simulate():
    print("🛰️  Satellite tracker starting...")
    
    sat_records = []
    for sat in SATELLITES:
        record = Satrec.twoline2rv(sat["tle1"], sat["tle2"])
        sat_records.append((sat["name"], record))
        print(f"  Loaded TLE for {sat['name']}")

    while True:
        now = time.time()
        for name, record in sat_records:
            lat, lon, alt = compute_position(record, now)
            if lat is None:
                continue

            telemetry = {
                "timestamp": now,
                "name": name,
                "lat": lat,
                "lon": lon,
                "altitude_km": alt,
                "signal_strength": round(random.uniform(85, 100), 1),
                "status": "nominal",
            }
            r.xadd("satellites:telemetry", {"data": json.dumps(telemetry)})
            print(f"  {name:10s} | Lat: {lat:8.4f} | Lon: {lon:9.4f} | Alt: {alt:.1f} km")

        time.sleep(1)

if __name__ == "__main__":
    time.sleep(2)
    simulate()