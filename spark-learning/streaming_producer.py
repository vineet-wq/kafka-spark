from kafka import KafkaProducer
import json,time,random
from datetime import datetime
producer=KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    acks='all',
    retries=10,
    retry_backoff_ms=300,
    batch_size=65536,
    linger_ms=10,
    buffer_memory=67108864,
    # compression_type='snappy',
    max_in_flight_requests_per_connection=5,
    # enable_idempotence=True,
    key_serializer=lambda k: str(k).encode('utf-8'),
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)
products = ['Laptop', 'Phone', 'Tablet', 'Monitor', 'Headphones', 'Mouse', 'Keyboard']
customers = ['Alice', 'Bob', 'Charlie', 'Diana', 'Eve', 'Frank', 'Grace']
prices = {
    'Laptop': 999.99,
    'Phone': 699.99,
    'Tablet': 449.99,
    'Monitor': 349.99,
    'Headphones': 149.99,
    'Mouse': 29.99,
    'Keyboard': 79.99
}
order_counter=1
print("🛒 Order Stream Producer Started!")
print("Sending orders to 'orders-stream' topic...")
print("Press Ctrl+C to stop\n")
try:
    while True:
        product=random.choice(products)
        quantity=random.randint(1,5)
        price=prices[product]
        order={
            'order_id':f'ORD-{order_counter:05d}',
            'customer':random.choice(customers),
            'product':product,
            'quantity':quantity,
            'price':price,
            'total_amount':round(quantity*price,2),
            'timestamp':datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'status':random.choice(['completed', 'pending', 'completed', 'completed'])
        }
        key=order['order_id']
        producer.send('orders-stream',key=key,value=order)
        order_counter+=1
        time.sleep(random.uniform(0.5,2))
except KeyboardInterrupt:
    print("\n\n🛑 Stopping order generator...")
finally:
    producer.flush()
    producer.close()