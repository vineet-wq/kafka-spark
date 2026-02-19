from kafka import KafkaProducer
from kafka.errors import KafkaError
import json
import time

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    key_serializer=lambda k: k.encode('utf-8') if k else None,
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    acks='all',  # Wait for all replicas
    retries=3,   # Retry 3 times on failure
    max_in_flight_requests_per_connection=1  # Ensure ordering
)

def send_with_retry(topic, key, value, max_retries=3):
    """Send message with retry logic"""
    
    for attempt in range(max_retries):
        try:
            print(f"🔄 Attempt {attempt + 1}: Sending {key}")
            
            future = producer.send(topic, key=key, value=value)
            record_metadata = future.get(timeout=10)
            
            print(f"✅ Success!")
            print(f"   Partition: {record_metadata.partition}")
            print(f"   Offset: {record_metadata.offset}\n")
            
            return True
            
        except KafkaError as e:
            print(f"❌ Error: {e}")
            
            if attempt < max_retries - 1:
                wait_time = 2 ** attempt  # Exponential backoff
                print(f"⏳ Retrying in {wait_time} seconds...\n")
                time.sleep(wait_time)
            else:
                print(f"💥 Failed after {max_retries} attempts!\n")
                return False

# Test the retry logic
messages = [
    {'key': 'order-201', 'value': {'order_id': 'order-201', 'status': 'pending'}},
    {'key': 'order-202', 'value': {'order_id': 'order-202', 'status': 'pending'}},
    {'key': 'order-203', 'value': {'order_id': 'order-203', 'status': 'pending'}},
]

for msg in messages:
    send_with_retry('orders', msg['key'], msg['value'])

producer.close()
print("Producer closed.")