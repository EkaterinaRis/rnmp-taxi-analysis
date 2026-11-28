import sys
from kafka import KafkaConsumer

bootstrap_servers = 'localhost:9092'
topic = sys.argv[1] if len(sys.argv) > 1 else 'sensors'

consumer = KafkaConsumer(topic,
                         bootstrap_servers=bootstrap_servers,
                         group_id='my_consumer_group',
                         auto_offset_reset='earliest',  
                         enable_auto_commit=False) 

try:
	for message in consumer:
		print(f"Received message: {message.value.decode('utf-8')}")
except KeyboardInterrupt:
	pass
finally:
	consumer.close()
