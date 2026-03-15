#!/usr/bin/env python3
"""
Kafka Producer - Collecte des données météo depuis OpenWeatherMap
Publie les événements dans le topic 'weather-stream'
"""

import json
import os
import time
from datetime import datetime
from dotenv import load_dotenv
from kafka import KafkaProducer
import requests

load_dotenv()

# Configuration
KAFKA_BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_NAME = "weather-stream"
API_KEY = os.getenv("OPENWEATHER_API_KEY")
CITY = os.getenv("CITY", "Dakar")
INTERVAL_SECONDS = 10


def create_producer():
    """
    Crée et configure le producer Kafka
    """
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
    )
    print(f"✅ Producer Kafka connecté aux brokers: {KAFKA_BOOTSTRAP_SERVERS}")
    return producer


def fetch_weather_data(city, api_key):
    """
    Récupère les données météo depuis l'API OpenWeatherMap

    Args:
        city: Nom de la ville
        api_key: Clé API OpenWeatherMap

    Returns:
        dict: Données météo ou None en cas d'erreur
    """
    url = f"http://api.openweathermap.org/data/2.5/weather"
    params = {
        "q": city,
        "appid": api_key,
        "units": "metric",  # Pour avoir les températures en Celsius
    }

    try:
        response = requests.get(url, params=params, timeout=10)
        response.raise_for_status()
        data = response.json()

        # Extraction des données pertinentes
        weather_data = {
            "city": city,
            "temperature": round(data["main"]["temp"], 1),
            "humidity": data["main"]["humidity"],
            "timestamp": int(datetime.now().timestamp()),
        }

        return weather_data

    except requests.exceptions.RequestException as e:
        print(f"❌ Erreur lors de la récupération des données météo: {e}")
        return None


def send_to_kafka(producer, topic, data):
    """
    Envoie un événement au topic Kafka

    Args:
        producer: Instance du KafkaProducer
        topic: Nom du topic
        data: Données à envoyer (dict)
    """
    try:
        # Utilise la ville comme clé pour garantir l'ordre des messages d'une même ville
        future = producer.send(topic, key=data["city"], value=data)

        # Attendre la confirmation d'envoi
        record_metadata = future.get(timeout=10)

        print(f"📤 Message envoyé: {data}")
        print(f"   → Topic: {record_metadata.topic}")
        print(f"   → Partition: {record_metadata.partition}")
        print(f"   → Offset: {record_metadata.offset}")
        print()

    except Exception as e:
        print(f"❌ Erreur lors de l'envoi du message: {e}")


def main():
    """
    Fonction principale du producer
    """
    print("=" * 60)
    print("🌤️  KAFKA WEATHER PRODUCER")
    print("=" * 60)
    print(f"Ville: {CITY}")
    print(f"Topic: {TOPIC_NAME}")
    print(f"Intervalle: {INTERVAL_SECONDS} secondes")
    print("=" * 60)
    print()

    # Vérification de la clé API
    if API_KEY == "VOTRE_CLE_API":
        print(
            "⚠️  ATTENTION: Veuillez remplacer 'VOTRE_CLE_API' par votre clé API OpenWeatherMap"
        )
        print(
            "   Vous pouvez obtenir une clé gratuite sur: https://openweathermap.org/api"
        )
        return

    # Création du producer
    producer = create_producer()

    try:
        message_count = 0

        while True:
            # Récupération des données météo
            weather_data = fetch_weather_data(CITY, API_KEY)

            if weather_data:
                # Envoi vers Kafka
                send_to_kafka(producer, TOPIC_NAME, weather_data)
                message_count += 1

            # Attendre avant la prochaine collecte
            time.sleep(INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print("\n🛑 Arrêt du producer demandé par l'utilisateur")

    finally:
        print(f"\n📊 Statistiques:")
        print(f"   Messages envoyés: {message_count}")
        producer.close()
        print("✅ Producer fermé proprement")


if __name__ == "__main__":
    main()
