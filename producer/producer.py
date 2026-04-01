import time
import json
import requests
from kafka import KafkaProducer

CITIES = ["London", "New York", "Tokyo", "Karachi", "Dubai"]
API_KEY = "be97f13454471077c18b079ba4859a1e"
KAFKA_BROKER = "localhost:9092"
TOPIC = "weather_raw"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

def fetch_weather(city):
    url = f"https://api.openweathermap.org/data/2.5/weather?q={city}&appid={API_KEY}&units=metric"
    resp = requests.get(url)
    data = resp.json()
    return {
        "city": city,
        "timestamp": int(time.time()),
        "temperature": data["main"]["temp"],
        "humidity": data["main"]["humidity"],
        "pressure": data["main"]["pressure"],
        "wind_speed": data["wind"]["speed"],
        "description": data["weather"][0]["description"]
    }

while True:
    for city in CITIES:
        record = fetch_weather(city)
        producer.send(TOPIC, record)
        print(f"Sent: {record}")
    producer.flush()
    time.sleep(60)
