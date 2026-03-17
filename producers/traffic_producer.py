"""
traffic_producer.py
--------------------
Publishes real-time traffic flow data for Bangalore road segments to Kafka.

Data source:
  - TomTom Traffic Flow API (real data, if TOMTOM_API_KEY is set)
  - Realistic synthetic fallback (time-of-day aware, if no key)

Kafka topic: bangalore-traffic-flow
Poll interval: 60 seconds
"""

import json
import time
import random
import os
import math
from datetime import datetime, timezone
from dotenv import load_dotenv
from confluent_kafka import Producer
from loguru import logger
import requests
from tenacity import retry, stop_after_attempt, wait_exponential

load_dotenv()

# ─────────────────────────────────────────
# Config
# ─────────────────────────────────────────
KAFKA_BROKER     = os.getenv("KAFKA_BROKER", "localhost:29092")
TOMTOM_API_KEY   = os.getenv("TOMTOM_API_KEY", "")
TOPIC            = "bangalore-traffic-flow"
POLL_INTERVAL    = 60   # seconds
USE_API          = bool(TOMTOM_API_KEY)

# ─────────────────────────────────────────
# Bangalore road segments
# Coordinates are (lat, lon) midpoints used for TomTom API calls
# ─────────────────────────────────────────
ROAD_SEGMENTS = [
    {"segment_id": "BLR_ORR_001", "name": "ORR Marathahalli to Bellandur",    "corridor": "ORR",        "lat": 12.9435, "lon": 77.6873, "free_flow_speed": 60.0},
    {"segment_id": "BLR_ORR_002", "name": "ORR Bellandur to Sarjapur",        "corridor": "ORR",        "lat": 12.9181, "lon": 77.6806, "free_flow_speed": 60.0},
    {"segment_id": "BLR_ORR_003", "name": "ORR Hebbal to Nagawara",           "corridor": "ORR",        "lat": 13.0407, "lon": 77.6085, "free_flow_speed": 60.0},
    {"segment_id": "BLR_MG_001",  "name": "MG Road Trinity to Brigade",       "corridor": "MG Road",    "lat": 12.9741, "lon": 77.6061, "free_flow_speed": 40.0},
    {"segment_id": "BLR_EF_001",  "name": "Electronic City Flyover",          "corridor": "EC",         "lat": 12.8729, "lon": 77.6555, "free_flow_speed": 80.0},
    {"segment_id": "BLR_WRD_001", "name": "Whitefield Road ITPL to WF",       "corridor": "Whitefield", "lat": 12.9774, "lon": 77.7386, "free_flow_speed": 50.0},
    {"segment_id": "BLR_HSR_001", "name": "Hosur Road Silk Board to EC",      "corridor": "Hosur Road", "lat": 12.8816, "lon": 77.6416, "free_flow_speed": 60.0},
    {"segment_id": "BLR_BNR_001", "name": "Bannerghatta Road JP Nagar to BG", "corridor": "BNR",        "lat": 12.8856, "lon": 77.5910, "free_flow_speed": 50.0},
    {"segment_id": "BLR_KGR_001", "name": "Kanakapura Road Jayanagar to BS",  "corridor": "KGR",        "lat": 12.9202, "lon": 77.5783, "free_flow_speed": 50.0},
    {"segment_id": "BLR_TML_001", "name": "Tumkur Road Yeshwanthpur to NMG",  "corridor": "Tumkur Road","lat": 13.0641, "lon": 77.5195, "free_flow_speed": 70.0},
]

# ─────────────────────────────────────────
# Congestion level from jam factor
# ─────────────────────────────────────────
def jam_factor_to_level(jam_factor: float) -> str:
    if jam_factor < 2.0:
        return "FREE"
    elif jam_factor < 4.0:
        return "SLOW"
    elif jam_factor < 7.0:
        return "HEAVY"
    else:
        return "BLOCKED"

# ─────────────────────────────────────────
# Synthetic traffic model
# Realistic Bangalore traffic patterns:
#   - Morning peak: 08:00 - 10:30
#   - Evening peak: 17:30 - 21:00
#   - Night:        23:00 - 05:00 (free flow)
#   - Weekend:      lighter overall
# ─────────────────────────────────────────
def get_congestion_multiplier() -> float:
    now = datetime.now()
    hour = now.hour + now.minute / 60.0
    weekday = now.weekday()  # 0=Monday, 6=Sunday

    is_weekend = weekday >= 5

    if is_weekend:
        if 10 <= hour <= 13 or 18 <= hour <= 21:
            return random.uniform(0.45, 0.65)
        return random.uniform(0.15, 0.35)

    # Weekday patterns
    if 8.0 <= hour <= 10.5:        # morning peak
        return random.uniform(0.55, 0.85)
    elif 17.5 <= hour <= 21.0:     # evening peak (worse in Bangalore)
        return random.uniform(0.65, 0.92)
    elif 12.0 <= hour <= 14.0:     # lunch hour
        return random.uniform(0.30, 0.50)
    elif 23.0 <= hour or hour <= 5.0:  # night
        return random.uniform(0.05, 0.15)
    else:
        return random.uniform(0.20, 0.40)

def synthetic_traffic_event(segment: dict) -> dict:
    """Generate a realistic synthetic traffic event for a segment."""
    congestion = get_congestion_multiplier()

    # Add per-segment noise (some roads are always worse)
    corridor_bias = {
        "ORR": 0.10,
        "Hosur Road": 0.15,
        "Whitefield": 0.12,
        "MG Road": 0.08,
    }.get(segment["corridor"], 0.05)

    effective_congestion = min(congestion + corridor_bias + random.uniform(-0.05, 0.05), 1.0)
    free_flow = segment["free_flow_speed"]
    current_speed = max(3.0, free_flow * (1.0 - effective_congestion) + random.uniform(-2, 2))
    jam_factor = round(effective_congestion * 10, 2)

    # Vehicle count correlated with congestion (more cars = slower)
    base_count = int(200 + effective_congestion * 800)
    vehicle_count = base_count + random.randint(-30, 30)

    return {
        "event_time":       datetime.now(timezone.utc).isoformat(),
        "segment_id":       segment["segment_id"],
        "segment_name":     segment["name"],
        "corridor":         segment["corridor"],
        "current_speed":    round(current_speed, 2),
        "free_flow_speed":  free_flow,
        "jam_factor":       jam_factor,
        "vehicle_count":    vehicle_count,
        "congestion_level": jam_factor_to_level(jam_factor),
        "lat":              segment["lat"],
        "lon":              segment["lon"],
        "source":           "SYNTHETIC",
    }

# ─────────────────────────────────────────
# TomTom Traffic Flow API
# Docs: https://developer.tomtom.com/traffic-api/documentation/traffic-flow/flow-segment-data
# ─────────────────────────────────────────
@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=2, max=10))
def fetch_tomtom_traffic(segment: dict) -> dict:
    """Fetch real traffic data from TomTom for a lat/lon point."""
    url = (
        f"https://api.tomtom.com/traffic/services/4/flowSegmentData/absolute/10/json"
        f"?point={segment['lat']},{segment['lon']}"
        f"&key={TOMTOM_API_KEY}"
    )
    response = requests.get(url, timeout=10)
    response.raise_for_status()
    data = response.json()

    flow = data.get("flowSegmentData", {})
    current_speed   = float(flow.get("currentSpeed", segment["free_flow_speed"]))
    free_flow_speed = float(flow.get("freeFlowSpeed", segment["free_flow_speed"]))

    # TomTom doesn't give jam_factor directly — derive it
    ratio = current_speed / max(free_flow_speed, 1)
    jam_factor = round((1 - ratio) * 10, 2)
    jam_factor = max(0.0, min(10.0, jam_factor))

    # TomTom gives currentTravelTime and freeFlowTravelTime
    current_tt   = flow.get("currentTravelTime", 0)
    freeflow_tt  = flow.get("freeFlowTravelTime", 0)
    vehicle_count = flow.get("confidence", 0)  # 0-1 confidence score

    return {
        "event_time":       datetime.now(timezone.utc).isoformat(),
        "segment_id":       segment["segment_id"],
        "segment_name":     segment["name"],
        "corridor":         segment["corridor"],
        "current_speed":    round(current_speed, 2),
        "free_flow_speed":  round(free_flow_speed, 2),
        "jam_factor":       jam_factor,
        "vehicle_count":    int(vehicle_count * 1000),  # normalized
        "congestion_level": jam_factor_to_level(jam_factor),
        "lat":              segment["lat"],
        "lon":              segment["lon"],
        "current_travel_time_s":  current_tt,
        "freeflow_travel_time_s": freeflow_tt,
        "source":           "TOMTOM",
    }

# ─────────────────────────────────────────
# Kafka producer setup
# ─────────────────────────────────────────
def create_producer() -> Producer:
    conf = {
        "bootstrap.servers": KAFKA_BROKER,
        "client.id":         "traffic-producer",
        "acks":              "all",
        "retries":           3,
        "retry.backoff.ms":  500,
    }
    return Producer(conf)

def delivery_report(err, msg):
    if err:
        logger.error(f"Delivery failed for {msg.key()}: {err}")
    else:
        logger.debug(f"Delivered to {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")

# ─────────────────────────────────────────
# Main loop
# ─────────────────────────────────────────
def main():
    producer = create_producer()
    mode = "TOMTOM API" if USE_API else "SYNTHETIC"
    logger.info(f"Traffic producer started | mode={mode} | broker={KAFKA_BROKER} | topic={TOPIC}")
    logger.info(f"Polling {len(ROAD_SEGMENTS)} Bangalore road segments every {POLL_INTERVAL}s")

    while True:
        batch_start = time.time()
        success_count = 0
        error_count = 0

        for segment in ROAD_SEGMENTS:
            try:
                if USE_API:
                    event = fetch_tomtom_traffic(segment)
                else:
                    event = synthetic_traffic_event(segment)

                producer.produce(
                    topic=TOPIC,
                    key=segment["segment_id"],
                    value=json.dumps(event),
                    callback=delivery_report,
                )
                success_count += 1
                logger.info(
                    f"{segment['segment_id']} | speed={event['current_speed']}km/h "
                    f"| jam={event['jam_factor']} | {event['congestion_level']}"
                )

            except Exception as e:
                logger.error(f"Error processing {segment['segment_id']}: {e}")
                # Fall back to synthetic if API fails
                if USE_API:
                    logger.warning(f"Falling back to synthetic for {segment['segment_id']}")
                    event = synthetic_traffic_event(segment)
                    event["source"] = "SYNTHETIC_FALLBACK"
                    producer.produce(
                        topic=TOPIC,
                        key=segment["segment_id"],
                        value=json.dumps(event),
                        callback=delivery_report,
                    )
                    success_count += 1
                else:
                    error_count += 1

            # Small delay between API calls to avoid rate limiting
            if USE_API:
                time.sleep(0.5)

        producer.flush()
        elapsed = time.time() - batch_start
        logger.info(f"Batch complete | sent={success_count} | errors={error_count} | elapsed={elapsed:.1f}s")

        # Wait for next poll cycle
        sleep_time = max(0, POLL_INTERVAL - elapsed)
        logger.info(f"Sleeping {sleep_time:.0f}s until next poll...")
        time.sleep(sleep_time)

if __name__ == "__main__":
    main()