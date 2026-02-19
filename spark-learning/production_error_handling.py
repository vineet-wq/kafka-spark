from kafka import KafkaConsumer,KafkaProducer
import json,time,logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s-%(levelname)s-%(message)s'
)
logger=logging.getLogger(__name__)
class ProductionConsumer:
    def __init__(self):
        self.consumer=KafkaConsumer(
            'orders-stream',
            bootstrap_servers=['localhost:9092'],
            group_id='production-group',
            enable_auto_commit=False,
            auto_offset_reset='earliest',
            value_deserializer=lambda m:json.loads(m.decode('utf-8'))
        )
        self.dlq_producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            key_serializer=lambda k: str(k).encode('utf-8'),    # Corrected spelling
            value_serializer=lambda v: json.dumps(v).encode('utf-8') # Corrected spelling
        )
        self.stats={
            'processed':0,
            'failed':0,
            'retried':0,
            'dlq_sent':0
        }
    def process_with_retry(self,message,max_retries=3):
        for attempt in range(max_retries):
            try:
                self.process_order(message.value)
                self.stats['processed']+=1
                return True
            except ValidationError as e:
                logger.error(f"Validation failed: {e}")
                self.send_to_dlq(message.value,str(e),'VALIDATION_ERROR')
                self.stats['dlq_sent']+=1
                return False
            except TransientError as e:
                if attempt<max_retries-1:
                    wait_time=(2**attempt)*0.1
                    logger.warning(f"Attempt {attempt+1} failed"
                                   f"retrying in {wait_time}s: {e}")
                    time.sleep(wait_time)
                    self.stats['retried']+=1
                else:
                    logger.error(f"All {max_retries} attempts failed")
                    self.send_to_dlq(message.value,str(e),'MAX_RETRIES')
                    self.stats['dlq_sent']+=1
                    self.stats['failed']+=1
                    return False
            except Exception as e:
                logger.error(f"Unexpected error: {e}")
                self.send_to_dlq(message.value,str(e),'UNKNOWN_ERROR')
                self.stats['dlq_sent']+=1
                self.stats['failed']+=1
                return False
    def process_order(self,order):
        if not order.get('order_id'):
            raise ValidationError("Missing order_id")
        if order.get('total_number',0)<0:
            raise ValidationError("Negative amount!")
        if hash(order['order_id'])%20==0:
            raise TransientError("Database temprorarily unvailable")
        logger.info(f"✅ Processed: {order['order_id']}"
                    f"! {order.get('customer')}"
                    f"! ${order.get('total_amount',0):.2f}"
                    )
    def send_to_dlq(self,message,error,error_type):
        dlq_message={
            'original_message':message,
            'error':error,
            'error_type':error_type,
            'failed_at':time.strftime('%Y-%m-%d %H:%M:%S'),
            'retry_count':3
        }
        self.dlq_producer.send('dead-letter-queue',value=dlq_message)
        logger.warning(f"🚨 Sent to DLQ: {error_type}")
    def print_stats(self):
        print("\n"+"="*50)
        print("📊 Processing Statistics:")
        print(f"   ✅ Processed: {self.stats['processed']}")
        print(f"  🔄 Retried: {self.stats['retried']}")
        print(f"  ❌ Failed: {self.stats['failed']}")
        print(f"   🚨 DLQ Sent: {self.stats['dlq_sent']}")
        total=sum(self.stats.values())
        if total>0:
            success_rate=(self.stats['processed']/total)*100
            print(f"   📈 Success Rate:{success_rate:.1f}%")
        print("="*50)
    def run(self):
        print("🚀 Production Consumer Started!")
        print("Ctrl+C to stop\n")
        try:
            for message in self.consumer:
                self.process_with_retry(message)
                total=sum(self.stats.values())
                if total%10==0:
                    self.print_stats()
                self.consumer.commit()
        except KeyboardInterrupt:
            print("\n🛑 Shutting down gracefully...")
            self.print_stats()
        finally:
            self.consumer.close()
            self.dlq_producer.flush()
            self.dlq_producer.close()
            print("✅ Consumer closed cleanly")
class ValidationError(Exception):
    pass
class TransientError(Exception):
    pass
if __name__=="__main__":
    consumer=ProductionConsumer()
    consumer.run()
