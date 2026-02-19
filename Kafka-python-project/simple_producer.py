from kafka import KafkaProducer
import json, time

producer=KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)
for i in range(10):
    message={
        'message_id':1,
        'content':f"This is message number {i}",
        'timestamp':time.time()
    }
    future=producer.send('python-kafka',message)
    record_metadata=future.get(timeout=10)
    print(message)
    print(record_metadata.topic)
    print(record_metadata.offset)
    print(record_metadata.partition)
    time.sleep(1)
producer.close()