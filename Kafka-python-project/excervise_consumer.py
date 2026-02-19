from kafka import KafkaConsumer, KafkaProducer
import json
consumer=KafkaConsumer(
    'exr',
    bootstrap_servers=['localhost:9092'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    enable_auto_commit=False,
    group_id='exr-group',
    auto_offset_reset='earliest'
)
producer=KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    key_serializer=lambda k: str(k).encode('utf-8'),
    value_serializer=lambda v: json.dumps(v).encode('utf-8')    
)
order_db={}
deny_db={}
total_revenue=0.0
try:
    for m in consumer:
        order=m.value
        order_id=order['order_id']
        total_price=order['price']*order['quantity']
        if order['quantity']>10 or order['price']>5000:
            rejected_order ={
                **order,
                'total_price': total_price,
                'status': 'rejected',
            }
            deny_db[order_id]=rejected_order
            producer.send('dead-letter-queue',key=order_id,value=rejected_order)
        else:
            total_revenue=total_revenue+total_price
            order_db[order_id]={
                **order,
                'total_price':total_price,
                'status':'processed'
            }
            print(f"✅ Processed: {order_id}")
            print(f"   Customer: {order['customer_id']}")
            print(f"   Price: {order['price']}")
            print(f"   Qty: {order['quantity']}")
            print(f"   Product: {order['quantity']}x {order['product']}")
            print(f"   Total: ${total_price:.2f}")
            print(f"   📊 Total Revenue: ${total_revenue:.2f}")
            print(f"   📦 Total Orders: {len(order_db)}")
            print(f"   Partition: {m.partition}")
            print()
            consumer.commit()
except KeyboardInterrupt:
    print("\n\n🛑 Shutting down order processor...")
    print(f"\n📊 Final Statistics:")
    print(f"   Total Orders Processed: {len(order_db)}")
    print(f"   Total Revenue: ${total_revenue:.2f}")
finally:
    producer.flush()
    consumer.close()