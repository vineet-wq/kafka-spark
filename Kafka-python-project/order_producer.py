from kafka import KafkaProducer
import json
import time
import random

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    key_serializer=lambda k: k.encode('utf-8'),
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("🛒 Order Generator Started!")
print("Generating random orders...\n")

order_counter = 1

try:
    while True:
        order = {
            'order_id': f'ORD-{order_counter:05d}',
            'customer_id': f'CUST-{random.randint(1, 100)}',
            'product': random.choice(['Laptop', 'Phone', 'Tablet', 'Headphones', 'Monitor']),
            'quantity': random.randint(1, 5),
            'price': round(random.uniform(50, 2000), 2),
            'timestamp': time.time()
        }
        
        key = order['order_id']
        
        producer.send('orders', key=key, value=order)
        
        print(f"📦 Order {order['order_id']}: "
              f"{order['quantity']}x {order['product']} = ${order['price']}")
        
        order_counter += 1
        time.sleep(random.uniform(0.5, 2))  # Random delay
        
except KeyboardInterrupt:
    print("\n\n🛑 Stopping order generator...")
finally:
    producer.close()
    print("✅ Producer closed.")