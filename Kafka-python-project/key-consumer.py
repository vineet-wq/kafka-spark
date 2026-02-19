from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'orders',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    enable_auto_commit=False,  # MANUAL COMMIT!
    group_id='order-processors',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("Order processor started...")
print("Processing orders (manual commit)\n")

try:
    for message in consumer:
        order = message.value
        
        print(f"📦 Processing Order:")
        print(f"   Order ID: {order['order_id']}")
        print(f"   Action: {order['action']}")
        print(f"   Amount: ${order['amount']}")
        print(f"   Partition: {message.partition}")
        print(f"   Offset: {message.offset}")
        
        # Simulate order processing
        try:
            # Your business logic here
            if order['action'] == 'created':
                print("   ✅ Order created in database")
            elif order['action'] == 'paid':
                print("   ✅ Payment processed")
            elif order['action'] == 'shipped':
                print("   ✅ Shipping notification sent")
            
            # COMMIT ONLY AFTER SUCCESSFUL PROCESSING!
            consumer.commit()
            print("   ✅ Offset committed")
            
        except Exception as e:
            print(f"   ❌ Error processing order: {e}")
            print("   ⚠️  Offset NOT committed - will retry")
        
        print()

except KeyboardInterrupt:
    print("\nShutting down...")
finally:
    consumer.close()
    print("Consumer closed.")