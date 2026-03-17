"""
sensor_simulator.py
--------------------
Simulates high-volume IoT sensor events for Bangalore road segments.
Each segment has multiple virtual sensors that fire independently.

Publishes ~120 events/minute across all segments.
Kafka topic: bangalore-sensor-events
"""

import json
import time
import random
import os
from datetime import datetime, timezone
from dotenv import load_dotenv
from confluent_kafka import Producer
from loguru import logger

load_dotenv()

KAFKA_BROKER      = os.getenv("KAFKA_BROKER", "localhost:29092")
TOPIC             = "bangalore-sensor-events"
EVENTS_PER_SECOND = 2   # per segment = ~20 events/sec total

# Virtual sensors per segment (loop detectors, radar guns)
SENSORS = []
for seg_id, name, corridor in [
    ("BLR_ORR_001", "ORR Marathahalli",    "ORR"),
    ("BLR_ORR_002", "ORR Bellandur",       "ORR"),
    ("BLR_ORR_003", "ORR Hebbal",          "ORR"),
    ("BLR_MG_001",  "MG Road",             "MG Road"),
    ("BLR_EF_001",  "EC Flyover",          "EC"),
    ("BLR_WRD_001", "Whitefield Road",     "Whitefield"),
    ("BLR_HSR_001", "Hosur Road",          "Hosur Road"),
    ("BLR_BNR_001", "Bannerghatta Road",   "BNR"),
    ("BLR_KGR_001", "Kanakapura Road",     "KGR"),
    ("BLR_TML_001", "Tumkur Road",         "Tumkur Road"),
]:
    for i in range(1, 4):   # 3 sensors per segment
        SENSORS.append({
            "sensor_id":  f"{seg_id}_S{i:02d}",
            "segment_id": seg_id,
            "name":       name,
            "corridor":   corridor,
            "lane":       i,
        })


def get_hour_factor() -> float:
    """Return a 0-1 traffic intensity factor based on time of day."""
    hour: float = datetime.now().hour + datetime.now().minute / 60.0
    if 8.0 <= hour <= 10.5:
        return random.uniform(0.75, 0.95)
    elif 17.5 <= hour <= 21.0:
        return random.uniform(0.80, 0.98)
    elif 23.0 <= hour or hour <= 5.0:
        return random.uniform(0.05, 0.15)
    else:
        return random.uniform(0.25, 0.55)


def generate_sensor_event(sensor: dict, intensity: float) -> dict:
    """Simulate a single loop detector / radar gun reading."""
    vehicle_detected: bool = random.random() < intensity

    # Declare typed variables up front so Pyre2 can resolve overloads
    spd: float
    vehicle_class: str | None
    occupancy: float

    if vehicle_detected:
        base_speed: float = 60.0 - (intensity * 45.0)
        spd = max(3.0, base_speed + random.gauss(0, 5))
        vehicle_class = random.choices(
            ["car", "bike", "truck", "auto", "bus"],
            weights=[50, 25, 8, 12, 5]
        )[0]
        occ_raw: float = random.uniform(0.1, min(0.95, intensity + 0.2))
        occupancy = round(float(occ_raw), 3)
    else:
        spd = 0.0
        vehicle_class = None
        occupancy = 0.0

    inten: float = float(intensity)
    return {
        "event_time":       datetime.now(timezone.utc).isoformat(),
        "sensor_id":        sensor["sensor_id"],
        "segment_id":       sensor["segment_id"],
        "segment_name":     sensor["name"],
        "corridor":         sensor["corridor"],
        "lane":             sensor["lane"],
        "vehicle_detected": vehicle_detected,
        "speed_kmh":        round(float(spd), 1) if vehicle_detected else 0.0,
        "vehicle_class":    vehicle_class,
        "occupancy":        occupancy,
        "intensity_factor": round(float(inten), 3),
        "source":           "IOT_SENSOR",
    }


def create_producer() -> Producer:
    return Producer({
        "bootstrap.servers": KAFKA_BROKER,
        "client.id":         "sensor-simulator",
        "acks":              1,           # faster, less strict for sensor data
        "linger.ms":         50,          # batch small messages
        "batch.size":        32768,
    })


def delivery_report(err, msg) -> None:
    if err:
        logger.error(f"Sensor delivery failed: {err}")


def main() -> None:
    producer = create_producer()
    logger.info(f"Sensor simulator started | {len(SENSORS)} sensors | broker={KAFKA_BROKER} | topic={TOPIC}")
    total_sent: int = 0

    while True:
        intensity: float = get_hour_factor()

        for sensor in SENSORS:
            event = generate_sensor_event(sensor, intensity)
            producer.produce(
                topic=TOPIC,
                key=sensor["sensor_id"],
                value=json.dumps(event),
                callback=delivery_report,
            )
            total_sent = total_sent + 1  # pyre-ignore[58]

        # Poll to handle callbacks without blocking
        producer.poll(0)

        # Flush every 100 events
        if total_sent % 100 == 0:  # pyre-ignore[58]
            producer.flush()
            logger.info(f"Total sensor events sent: {total_sent} | intensity={intensity:.2f}")

        time.sleep(1.0 / EVENTS_PER_SECOND)


if __name__ == "__main__":
    main()