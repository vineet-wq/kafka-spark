from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'orders',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    enable_auto_commit=False,
    group_id='order-processing-service',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

# Simulated database
orders_db = {}
total_revenue = 0.0

print("💼 Order Processing Service Started!")
print("Listening for orders...\n")

try:
    for message in consumer:
        order = message.value
        
        # Process order
        order_id = order['order_id']
        # total_price = order['quantity'] * order['price']
        
        # Save to "database"
        orders_db[order_id] = {
            **order,
            'order id': order_id,
            'status': 'processed'
        }
        
        # total_revenue += total_price
        
        print(f"✅ Processed: {order_id}")
        # print(f"   Customer: {order['customer_id']}")
        # print(f"   Product: {order['quantity']}x {order['product']}")
        # print(f"   Total: ${total_price:.2f}")
        # print(f"   📊 Total Revenue: ${total_revenue:.2f}")
        print(f"   📦 Total Orders: {len(orders_db)}")
        print()
        
        # Commit offset after successful processing
        consumer.commit()
        
except KeyboardInterrupt:
    print("\n\n🛑 Shutting down order processor...")
    print(f"\n📊 Final Statistics:")
    print(f"   Total Orders Processed: {len(orders_db)}")
    print(f"   Total Revenue: ${total_revenue:.2f}")
finally:
    consumer.close()
    print("✅ Consumer closed.")