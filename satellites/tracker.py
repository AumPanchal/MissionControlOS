# pull in standard python stuff and redis plus the sgp4 library which handles the actual orbital mechanics math
import redis
import json
import time
import os
import math
import random
from sgp4.api import Satrec, jday

# grab redis url from environment and connect
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
r = redis.from_url(REDIS_URL)

# this is real tracking data called two line elements or tle for short
# it gives the exact orbital trajectory for the space station and some weather satellites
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

# this function takes the orbital data and figures out exactly where the satellite is right now
def compute_position(sat_record, timestamp):
    
    # convert the standard unix timestamp into a time struct
    t = time.gmtime(timestamp)
    
    # sgp4 needs time in julian days so we convert the year month day and fractions of a second into that format
    jd, fr = jday(t.tm_year, t.tm_mon, t.tm_mday, t.tm_hour, t.tm_min, t.tm_sec + (timestamp % 1))
    
    # run the heavy orbital math to get the error code position vector and velocity vector
    e, r_vec, v_vec = sat_record.sgp4(jd, fr)
    
    # if error code isnt zero something broke in the math so just bail out
    if e != 0:
        return None, None, None

    # grab the raw 3d coordinates relative to the center of the earth
    x, y, z = r_vec
    
    # use basic trig to convert that 3d space vector into a longitude angle
    lon = math.degrees(math.atan2(y, x))
    
    # calculate the flat distance from the center ignoring height
    hyp = math.sqrt(x**2 + y**2)
    
    # use that flat distance and the z height to figure out the latitude angle
    lat = math.degrees(math.atan2(z, hyp))
    
    # calculate absolute distance from center of earth and subtract the earths radius to get height in kilometers
    alt = math.sqrt(x**2 + y**2 + z**2) - 6371
    
    # the earth is spinning under the satellite so we have to calculate the greenwich mean sidereal time
    # basically figuring out how much the earth has rotated since a specific reference date
    gmst = (18.697374558 + 24.06570982441908 * ((time.time() - 946728000) / 86400.0)) % 24
    
    # shift the longitude based on the earth spinning 15 degrees every hour
    lon = (lon - gmst * 15) % 360
    
    # wrap the longitude so it stays between negative 180 and positive 180 standard gps format
    if lon > 180:
        lon -= 360

    return round(lat, 4), round(lon, 4), round(alt, 2)


# main loop to track everything and push it
def simulate():
    print("satellite tracker starting...")
    
    sat_records = []
    
    # loop through our hardcoded list and load the text strings into the sgp4 math objects
    for sat in SATELLITES:
        record = Satrec.twoline2rv(sat["tle1"], sat["tle2"])
        sat_records.append((sat["name"], record))
        print(f"  loaded tle for {sat['name']}")

    # run forever
    while True:
        # grab the exact time right now
        now = time.time()
        
        # go through every loaded satellite
        for name, record in sat_records:
            # pass the math object and the time into our function to get the gps coordinates
            lat, lon, alt = compute_position(record, now)
            
            # skip if the math failed
            if lat is None:
                continue

            # pack the data into a clean dictionary
            telemetry = {
                "timestamp": now,
                "name": name,
                "lat": lat,
                "lon": lon,
                "altitude_km": alt,
                # just fake a signal strength bouncing around 85 to 100 percent so the anomaly detector has something to look at
                "signal_strength": round(random.uniform(85, 100), 1),
                "status": "nominal",
            }
            
            # dump the payload into the redis stream
            r.xadd("satellites:telemetry", {"data": json.dumps(telemetry)})
            print(f"  {name:10s} | lat: {lat:8.4f} | lon: {lon:9.4f} | alt: {alt:.1f} km")

        # wait a second before checking positions again
        time.sleep(1)


# standard python start block
if __name__ == "__main__":
    # wait a bit for redis to start
    time.sleep(2)
    simulate()