from kafka import KafkaConsumer
import json
consumer=KafkaConsumer(
    'high-value-orders',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    group_id='alter-monitor',
    enable_auto_commit=False,
    fetch_min_bytes=1048576,
    fetch_max_wait_ms=500,
    max_partition_fetch_bytes=10485760,
    max_poll_records=1000,
    session_timeout_ms=30000,
    heartbeat_interval_ms=10000,
    max_poll_interval_ms=300000,
    value_deserializer=lambda m:json.loads(m.decode("utf-8"))
)
print("=" * 60)
print("🚨 HIGH VALUE ORDER MONITOR")
print("Watching for orders > $1000...")
print("=" * 60)
print()
total_alers=0
total_value=0.0
try:
    for message in consumer:
        order=message.value
        total_alers+=1
        total_value+=order.get('total_amount',0)
        print(f"🚨 ALERT #{total_alers}!")
        print(f"   Order ID: {order['order_id']}")
        print(f"   Customer: {order['customer']}")
        print(f"   Product:  {order['product']}")
        print(f"   Amount:   ${order['total_amount']}")
        print(f"   💰 Total Alerted Value: ${total_value:.2f}")
        print()
        consumer.commit()
except KeyboardInterrupt:
    print("\nShutting down...")
finally:
    consumer.close()
    print("Consumer closed.")
