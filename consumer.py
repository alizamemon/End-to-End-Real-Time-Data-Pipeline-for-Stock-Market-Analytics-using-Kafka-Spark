from kafka import KafkaConsumer
import json

# Kafka Consumer setup
consumer = KafkaConsumer(
    'stock_data',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest', # Purana data bhi read karega
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Consumer ready ! Waiting for data...")

try:
    for message in consumer:
        data = message.value
        print(f"Received: {data['symbol']} | Price: {data['price']} | Time: {data['timestamp']}")
except KeyboardInterrupt:
    print("Consumer stopping...")