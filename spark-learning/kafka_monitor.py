from kafka.admin import KafkaAdminClient,NewTopic
from kafka import KafkaConsumer,KafkaProducer
import json, time
def monitor_kafka_health():
    print("=" * 60)
    print("📊 KAFKA HEALTH MONITOR")
    print("=" * 60)
    print()
    try:
        admin=KafkaAdminClient(bootstrap_servers=['localhost:9092'])
        topics=admin.list_topics()
        print(f"✅ Kafka Broker: HEALTHY")
        print(f"   Total Topics: {len(topics)}")
        print(f"   Topics: {', '.join(sorted(topics))}")
        print()
        admin.close() 
    except Exception as e:
        print(f"❌ Kafka Broker: UNHEALTHY - {e}")
        return
def monitor_consumer_lag():
    print("=" * 60)
    print("📈 CONSUMER LAG MONITOR")
    print("=" * 60)
    print()
    consumer=KafkaConsumer(
        bootstrap_servers=['localhost:9092'],
        group_id='lag-monitor'
    )
    topics=['high-value-orders','orders-stream']
    for topic in topics:
        try:
            partitions=consumer.partitions_for_topic(topic)
            if not partitions:
                print(f"⚠️  {topic}: No partitions found")
                continue
            total_lag=0
            print(f"📊 Topic: {topic}")
            for partition in partitions:
                from kafka import TopicPartition
                tp=TopicPartition(topic,partition)
                consumer.assign([tp])
                consumer.seek_to_end(tp)
                end_offset=consumer.position(tp)
                consumer.seek_to_beginning(tp)
                start_offset=consumer.position(tp)
                total_msgs=end_offset-start_offset
                current_offset = consumer.committed(tp)
                lag=end_offset-current_offset
                print(f"   Partition {partition}: "
                      f"{total_msgs} messages "
                      f"(offsets {start_offset}-{end_offset})"
                      f"lag = {lag}")
                total_lag+=total_msgs
            print(f"   Total messages: {total_lag}")
            print()
        except Exception as e:
            print(f"   Error checking {topic}: {e}")
            print()           
    consumer.close()
if __name__=="__main__":
    monitor_kafka_health()
    monitor_consumer_lag()
