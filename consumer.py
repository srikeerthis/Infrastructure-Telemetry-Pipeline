import os
import json
from kafka import KafkaConsumer
from dotenv import load_dotenv

load_dotenv()

consumer = KafkaConsumer(
    'server-metrics',
    bootstrap_servers=[os.getenv("KAFKA_BROKER", "localhost:9092")],
    # Consumer group name - Kafka tracks offsets per group
    group_id='metrics-processor',
    # Start from earliest message if this group has no saved offset
    auto_offset_reset='earliest',
    # Automatically commit offsets every 5 seconds
    enable_auto_commit=True,
    # Deserialize JSON bytes back to Python dict
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("Consumer started in group 'metrics-processor'")
print("Listening on topic 'server-metrics'...\n")

# Track some stats to make it interesting
partition_counts = {}
high_cpu_alerts = []

try:
    for message in consumer:
        # message object contains everything:
        #   .topic, .partition, .offset, .key, .value, .timestamp
        metric = message.value
        partition = message.partition
        offset = message.offset

        # Count messages per partition
        partition_counts[partition] = partition_counts.get(partition, 0) + 1

        # Detect high CPU (simulating what an alerting consumer would do)
        if metric['cpu_pct'] > 80:
            high_cpu_alerts.append(metric)
            print(
                f"🔴 HIGH CPU ALERT | {metric['server_id']} | "
                f"cpu={metric['cpu_pct']}% | "
                f"partition={partition} offset={offset}"
            )

        # Print progress every 50 messages
        total = sum(partition_counts.values())
        if total % 50 == 0:
            print(f"[{total} processed] Partition distribution: {dict(partition_counts)}")

except KeyboardInterrupt:
    total = sum(partition_counts.values())
    print(f"\n--- Consumer Summary ---")
    print(f"Total messages processed: {total}")
    print(f"Messages per partition: {dict(partition_counts)}")
    print(f"High CPU alerts: {len(high_cpu_alerts)}")
    if high_cpu_alerts:
        print(f"Servers with alerts: {set(a['server_id'] for a in high_cpu_alerts)}")
finally:
    consumer.close()