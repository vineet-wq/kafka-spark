from kafka import KafkaConsumer
import json

# Create consumer instance
consumer = KafkaConsumer(
    'python-kafka',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='python-consumer-group',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("Consumer started. Waiting for messages...")
print("Press Ctrl+C to stop\n")

try:
    for message in consumer:
        print(f"📨 Received message:")
        print(f"   Partition: {message.partition}")
        print(f"   Offset: {message.offset}")
        print(f"   Key: {message.key}")
        print(f"   Value: {message.value}")
        consumer.commit()
        print()
        
except KeyboardInterrupt:
    print("\nStopping consumer...")
finally:
    consumer.close()
    print("Consumer closed.")