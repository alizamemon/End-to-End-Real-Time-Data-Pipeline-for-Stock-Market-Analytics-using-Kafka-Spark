from kafka import KafkaProducer
import yfinance as yf
import json
import time

# Kafka Producer setup
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    api_version=(0, 10, 1),
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

print("Producer started... Collecting real-time Apple Stock data.")

# AAPL ka ticker setup
stock = yf.Ticker("AAPL") 

try:
    while True:
        # Latest price fetch karna
        df = stock.history(period="1d", interval="1m") # interval 1m zyada behtar hai real-time k liye
        if not df.empty:
            price = df['Close'].iloc[-1]

            data = {
                'symbol': 'AAPL',
                'price': float(price),
                'timestamp': time.time()
            }

            # Topic name check kar lein: 'stock_data'
            producer.send('stock_data', value=data)
            print(f"Sent to Kafka: {data}")
        
        time.sleep(2) # 2 seconds ka wait
except KeyboardInterrupt:
    print("Producer stopped.")