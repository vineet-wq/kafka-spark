from kafka import KafkaProducer
import json
import time

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    key_serializer=lambda k: k.encode('utf-8'),
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Sending orders with keys...\n")

# Simulate orders from different users
orders = [
    {'user_id': 'user-1', 'order_id': 'order-101', 'amount': 99.99, 'action': 'created'},
    {'user_id': 'user-2', 'order_id': 'order-102', 'amount': 149.99, 'action': 'created'},
    {'user_id': 'user-1', 'order_id': 'order-101', 'amount': 99.99, 'action': 'paid'},
    {'user_id': 'user-3', 'order_id': 'order-103', 'amount': 79.99, 'action': 'created'},
    {'user_id': 'user-1', 'order_id': 'order-101', 'amount': 99.99, 'action': 'shipped'},
    {'user_id': 'user-2', 'order_id': 'order-102', 'amount': 149.99, 'action': 'paid'},
]

for order in orders:
    key = order['order_id']  # Use order_id as key
    
    future = producer.send(
        topic='orders',
        key=key,
        value=order
    )
    
    metadata = future.get(timeout=10)
    
    print(f"✅ Sent: {order}")
    print(f"   Key: {key}")
    print(f"   Partition: {metadata.partition}")
    print(f"   Offset: {metadata.offset}")
    print()
    
    time.sleep(0.5)

producer.close()
print("All orders sent!")