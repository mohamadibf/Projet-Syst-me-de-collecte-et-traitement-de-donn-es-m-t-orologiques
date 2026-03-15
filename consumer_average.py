#!/usr/bin/env python3
"""
Kafka Consumer - Agrégation des températures
Calcule la température moyenne sur des fenêtres de 60 secondes
et stocke les résultats dans un fichier CSV
"""

import json
import csv
import os
from datetime import datetime
from kafka import KafkaConsumer
from collections import defaultdict
import time

# Configuration
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9092']
TOPIC_NAME = 'weather-stream'
GROUP_ID = 'weather-aggregate-group'
WINDOW_SECONDS = 60
CSV_FILE = 'weather_averages.csv'
BUFFER_SIZE = 5  # Nombre d'agrégations avant écriture CSV

class TemperatureAggregator:
    """
    Classe pour agréger les températures par fenêtre temporelle
    """
    
    def __init__(self, window_seconds):
        self.window_seconds = window_seconds
        self.data_buffer = defaultdict(list)  # {city: [(temp, timestamp), ...]}
        self.results_buffer = []
        self.window_start_time = None
        
    def add_measurement(self, city, temperature, timestamp):
        """
        Ajoute une mesure au buffer
        
        Args:
            city: Nom de la ville
            temperature: Température mesurée
            timestamp: Timestamp de la mesure
        """
        if self.window_start_time is None:
            self.window_start_time = timestamp
        
        self.data_buffer[city].append((temperature, timestamp))
    
    def should_aggregate(self, current_timestamp):
        """
        Vérifie si la fenêtre temporelle est écoulée
        
        Args:
            current_timestamp: Timestamp actuel
        
        Returns:
            bool: True si la fenêtre est écoulée
        """
        if self.window_start_time is None:
            return False
        
        return (current_timestamp - self.window_start_time) >= self.window_seconds
    
    def compute_aggregates(self):
        """
        Calcule les moyennes pour chaque ville et réinitialise le buffer
        
        Returns:
            list: Liste des agrégations [{city, avg_temp, timestamp}, ...]
        """
        aggregates = []
        
        for city, measurements in self.data_buffer.items():
            if measurements:
                temperatures = [temp for temp, _ in measurements]
                avg_temperature = round(sum(temperatures) / len(temperatures), 2)
                
                aggregate = {
                    'city': city,
                    'average_temperature': avg_temperature,
                    'timestamp': int(self.window_start_time),
                    'num_measurements': len(measurements)
                }
                
                aggregates.append(aggregate)
                
                # Affichage dans la console
                print("=" * 70)
                print(f"📊 AGRÉGATION - Fenêtre de {self.window_seconds}s")
                print(f"📍 Ville: {city}")
                print(f"🌡️  Température moyenne: {avg_temperature}°C")
                print(f"📈 Nombre de mesures: {len(measurements)}")
                print(f"🕐 Timestamp fenêtre: {self.format_timestamp(self.window_start_time)}")
                print("=" * 70)
                print()
        
        # Réinitialisation pour la prochaine fenêtre
        self.data_buffer.clear()
        self.window_start_time = None
        
        return aggregates
    
    @staticmethod
    def format_timestamp(timestamp):
        """Formate un timestamp Unix"""
        dt = datetime.fromtimestamp(timestamp)
        return dt.strftime("%Y-%m-%d %H:%M:%S")

class CSVWriter:
    """
    Classe pour gérer l'écriture dans le fichier CSV
    """
    
    def __init__(self, filename):
        self.filename = filename
        self.initialize_csv()
    
    def initialize_csv(self):
        """
        Crée le fichier CSV avec les en-têtes s'il n'existe pas
        """
        if not os.path.exists(self.filename):
            with open(self.filename, 'w', newline='', encoding='utf-8') as f:
                writer = csv.writer(f)
                writer.writerow(['city', 'average_temperature', 'timestamp', 'datetime', 'num_measurements'])
            print(f"✅ Fichier CSV créé: {self.filename}\n")
    
    def write_aggregates(self, aggregates):
        """
        Écrit les agrégations dans le CSV
        
        Args:
            aggregates: Liste des agrégations à écrire
        """
        if not aggregates:
            return
        
        with open(self.filename, 'a', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            for agg in aggregates:
                dt = datetime.fromtimestamp(agg['timestamp'])
                writer.writerow([
                    agg['city'],
                    agg['average_temperature'],
                    agg['timestamp'],
                    dt.strftime("%Y-%m-%d %H:%M:%S"),
                    agg['num_measurements']
                ])
        
        print(f"💾 {len(aggregates)} agrégation(s) écrite(s) dans {self.filename}\n")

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
        auto_offset_reset='earliest',
        enable_auto_commit=True
    )
    print(f"✅ Consumer connecté au topic: {TOPIC_NAME}")
    print(f"   Consumer Group: {GROUP_ID}")
    print()
    return consumer

def main():
    """
    Fonction principale du consumer d'agrégation
    """
    print("=" * 70)
    print("📊 KAFKA WEATHER CONSUMER - AGRÉGATION DES TEMPÉRATURES")
    print("=" * 70)
    print(f"Topic: {TOPIC_NAME}")
    print(f"Fenêtre temporelle: {WINDOW_SECONDS} secondes")
    print(f"Fichier CSV: {CSV_FILE}")
    print(f"Taille du buffer: {BUFFER_SIZE} agrégations")
    print(f"Consumer Group: {GROUP_ID}")
    print("=" * 70)
    print()
    print("⏳ En attente de messages...\n")
    
    # Initialisation
    consumer = create_consumer()
    aggregator = TemperatureAggregator(WINDOW_SECONDS)
    csv_writer = CSVWriter(CSV_FILE)
    results_buffer = []
    
    try:
        message_count = 0
        
        for message in consumer:
            data = message.value
            
            city = data.get('city')
            temperature = data.get('temperature')
            timestamp = data.get('timestamp')
            
            # Ajout de la mesure à l'agrégateur
            aggregator.add_measurement(city, temperature, timestamp)
            message_count += 1
            
            # Vérification si la fenêtre est écoulée
            if aggregator.should_aggregate(timestamp):
                # Calcul des agrégations
                aggregates = aggregator.compute_aggregates()
                
                # Ajout au buffer de résultats
                results_buffer.extend(aggregates)
                
                # Écriture périodique dans le CSV
                if len(results_buffer) >= BUFFER_SIZE:
                    csv_writer.write_aggregates(results_buffer)
                    results_buffer.clear()
    
    except KeyboardInterrupt:
        print("\n🛑 Arrêt du consumer demandé par l'utilisateur")
    
    finally:
        # Écriture des données restantes dans le buffer
        if results_buffer:
            csv_writer.write_aggregates(results_buffer)
        
        # Finalisation de la fenêtre en cours si nécessaire
        if aggregator.data_buffer:
            print("\n📝 Finalisation de la dernière fenêtre en cours...")
            current_time = int(time.time())
            aggregator.window_start_time = current_time - WINDOW_SECONDS
            final_aggregates = aggregator.compute_aggregates()
            if final_aggregates:
                csv_writer.write_aggregates(final_aggregates)
        
        print(f"\n📊 Statistiques:")
        print(f"   Messages traités: {message_count}")
        print(f"   Fichier CSV: {CSV_FILE}")
        consumer.close()
        print("✅ Consumer fermé proprement")

if __name__ == "__main__":
    main()