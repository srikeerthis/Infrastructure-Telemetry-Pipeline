import os
import json
import time
import random
from datetime import datetime, timezone
from kafka import KafkaProducer
from dotenv import load_dotenv

load_dotenv()

# Create producer - connects to our local Kafka broker
producer = KafkaProducer(
    bootstrap_servers=[os.getenv("KAFKA_BROKER", "localhost:9092")],
    # Serialize our Python dict → JSON bytes before sending
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    # Use server_id as the key so all metrics from the same server
    # always go to the SAME partition (consistent ordering per server)
    key_serializer=lambda k: k.encode('utf-8')
)

# Simulate 10 servers
SERVER_IDS = [f"server-{i:02d}" for i in range(1, 11)]

# Base profiles - each server has different "normal" ranges
# This makes the data realistic, not just random noise
SERVER_PROFILES = {
    sid: {
        "base_cpu": random.uniform(20, 60),
        "base_mem": random.uniform(40, 75),
        "base_disk": random.uniform(30, 70),
    }
    for sid in SERVER_IDS
}

def generate_metric(server_id: str) -> dict:
    """Generate a single telemetry reading for a server."""
    profile = SERVER_PROFILES[server_id]

    # Add realistic noise around the baseline
    # Occasionally spike CPU to simulate load (10% chance)
    cpu_spike = random.random() < 0.10
    cpu = min(100, profile["base_cpu"] + random.gauss(0, 5) + (30 if cpu_spike else 0))

    return {
        "server_id": server_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "cpu_pct": round(max(0, cpu), 2),
        "mem_pct": round(max(0, min(100, profile["base_mem"] + random.gauss(0, 3))), 2),
        "disk_pct": round(max(0, min(100, profile["base_disk"] + random.gauss(0, 1))), 2),
        "iops": round(max(0, random.gauss(500, 150)), 0),
    }

print("Starting telemetry producer... (Ctrl+C to stop)")
print(f"Sending metrics for {len(SERVER_IDS)} servers to topic 'server-metrics'")
print()

msg_count = 0
try:
    while True:
        for server_id in SERVER_IDS:
            metric = generate_metric(server_id)

            # key=server_id ensures all data from same server → same partition
            # This is CRITICAL for ordered processing per server
            future = producer.send(
                topic='server-metrics',
                key=server_id,
                value=metric
            )

            # .get(timeout=10) blocks until Kafka acknowledges receipt
            # In production you'd use callbacks instead for async
            record_metadata = future.get(timeout=10)

            msg_count += 1
            if msg_count % 10 == 0:
                print(
                    f"[{msg_count}] {server_id} → partition {record_metadata.partition} "
                    f"offset {record_metadata.offset} | "
                    f"cpu={metric['cpu_pct']}%"
                )

        # All 10 servers sent → wait 1 second → next batch
        time.sleep(1)

except KeyboardInterrupt:
    print(f"\nStopped. Sent {msg_count} messages total.")
finally:
    producer.flush()
    producer.close()