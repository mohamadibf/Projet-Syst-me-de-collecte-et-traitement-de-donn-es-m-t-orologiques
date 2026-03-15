#!/usr/bin/env python3
"""
Kafka Consumer - Filtrage des températures
Lit les messages du topic 'weather-stream' et affiche le statut de température
"""

import json
from kafka import KafkaConsumer
from datetime import datetime

# Configuration
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9092']
TOPIC_NAME = 'weather-stream'
GROUP_ID = 'weather-filter-group'
TEMPERATURE_THRESHOLD = 30.0

def create_consumer():
    """
    Crée et configure le consumer Kafka
    """
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        key_deserializer=lambda k: k.decode('utf-8') if k else None,
        auto_offset_reset='earliest',  # Lire depuis le début si nouveau consumer group
        enable_auto_commit=True
    )
    print(f"✅ Consumer connecté au topic: {TOPIC_NAME}")
    print(f"   Consumer Group: {GROUP_ID}")
    print()
    return consumer

def classify_temperature(temperature):
    """
    Classe la température selon le seuil défini
    
    Args:
        temperature: Température en Celsius
    
    Returns:
        str: Statut de la température
    """
    if temperature > TEMPERATURE_THRESHOLD:
        return "🔥 Température élevée"
    else:
        return "✅ Température normale"

def format_timestamp(timestamp):
    """
    Formate un timestamp Unix en date lisible
    
    Args:
        timestamp: Timestamp Unix
    
    Returns:
        str: Date formatée
    """
    dt = datetime.fromtimestamp(timestamp)
    return dt.strftime("%Y-%m-%d %H:%M:%S")

def process_message(message):
    """
    Traite et affiche un message Kafka
    
    Args:
        message: Message Kafka reçu
    """
    data = message.value
    
    # Extraction des informations
    city = data.get('city', 'N/A')
    temperature = data.get('temperature', 0)
    humidity = data.get('humidity', 0)
    timestamp = data.get('timestamp', 0)
    
    # Classification de la température
    status = classify_temperature(temperature)
    
    # Affichage
    print("─" * 70)
    print(f"📍 Ville: {city}")
    print(f"🌡️  Température: {temperature}°C")
    print(f"💧 Humidité: {humidity}%")
    print(f"🕐 Timestamp: {format_timestamp(timestamp)}")
    print(f"📊 Statut: {status}")
    print(f"📦 Partition: {message.partition} | Offset: {message.offset}")
    print("─" * 70)
    print()

def main():
    """
    Fonction principale du consumer
    """
    print("=" * 70)
    print("🔥 KAFKA WEATHER CONSUMER - FILTRAGE DES TEMPÉRATURES")
    print("=" * 70)
    print(f"Topic: {TOPIC_NAME}")
    print(f"Seuil de température: {TEMPERATURE_THRESHOLD}°C")
    print(f"Consumer Group: {GROUP_ID}")
    print("=" * 70)
    print()
    print("⏳ En attente de messages...\n")
    
    # Création du consumer
    consumer = create_consumer()
    
    try:
        message_count = 0
        
        # Lecture des messages en continu
        for message in consumer:
            process_message(message)
            message_count += 1
    
    except KeyboardInterrupt:
        print("\n🛑 Arrêt du consumer demandé par l'utilisateur")
    
    finally:
        print(f"\n📊 Statistiques:")
        print(f"   Messages traités: {message_count}")
        consumer.close()
        print("✅ Consumer fermé proprement")

if __name__ == "__main__":
    main()