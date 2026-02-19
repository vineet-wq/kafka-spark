from kafka import KafkaProducer
import json, time,random
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    key_serializer=lambda k: k.encode('utf-8') if k is not None else None,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)
order_counter=1
try:
    while True:
        order={
            'order_id':f'ORD-{order_counter:05d}',
            'customer_id':f'CUST-{random.randint(1,1000)}',
            'product':random.choice(['Laptop', 'Phone', 'Tablet', 'Headphones', 'Monitor']),
            'price':round(random.randint(1,100000)),
            'quantity':random.randint(1,20),
            'time':time.time()
        }
        key=order['order_id']
        producer.send('exr',key=key,value=order)
        order_counter=order_counter+1
        time.sleep(random.uniform(0.5,2))
except KeyboardInterrupt:
    print("\n\n🛑 Stopping order generator...")
finally:
    producer.close()
