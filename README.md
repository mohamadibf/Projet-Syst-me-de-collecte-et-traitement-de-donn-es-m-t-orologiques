# Devoir Apache Kafka — Streaming de données météo

Projet de traitement de flux en temps réel avec **Apache Kafka**. Un producteur collecte des données météorologiques depuis l'API OpenWeatherMap et les publie dans un topic Kafka. Deux consommateurs traitent ces événements en parallèle.

## Architecture

```
OpenWeatherMap API
       │
       ▼
  producer.py  ──────────►  Topic: weather-stream
                                    │
                    ┌───────────────┴───────────────┐
                    ▼                               ▼
             consumer.py                 consumer_average.py
        (Filtrage température)       (Agrégation par fenêtre 60s)
                                              │
                                              ▼
                                     weather_averages.csv
```

## Composants

| Fichier | Rôle |
|---|---|
| `producer.py` | Collecte les données météo toutes les 10 s et les publie dans `weather-stream` |
| `consumer.py` | Consomme le flux et classe chaque message selon un seuil de 30 °C |
| `consumer_average.py` | Calcule la température moyenne sur des fenêtres de 60 s et exporte en CSV |
| `docker-compose.yml` | Déploie Zookeeper + Kafka (Confluent 7.5.0) |

## Prérequis

- [Docker](https://docs.docker.com/get-docker/) et Docker Compose
- Python 3.8+
- Clé API [OpenWeatherMap](https://openweathermap.org/api)

## Installation

```bash
# Cloner le dépôt
git clone <url-du-repo>
cd "Devoir apache kafka"

# Créer un environnement virtuel
python -m venv .venv
source .venv/bin/activate

# Installer les dépendances
pip install -r requirements.txt
```

## Configuration

Avant de lancer le producteur, renseignez votre clé API OpenWeatherMap dans `producer.py` :

```python
API_KEY = 'votre_clé_api'
CITY    = 'Dakar'          # Ville cible
```

## Démarrage

### 1. Lancer l'infrastructure Kafka

```bash
docker compose up -d
```

Attendez quelques secondes que Kafka soit prêt.

### 2. Lancer le producteur

```bash
python producer.py
```

### 3. Lancer les consommateurs (dans des terminaux séparés)

```bash
# Consommateur de filtrage
python consumer.py

# Consommateur d'agrégation
python consumer_average.py
```

## Sortie

- **`consumer.py`** affiche en temps réel le statut de chaque mesure :
  - `🔥 Température élevée` si T > 30 °C
  - `✅ Température normale` sinon

- **`consumer_average.py`** génère `weather_averages.csv` avec les colonnes :
  - `city`, `average_temperature`, `window_start`, `window_end`, `message_count`

## Arrêt

```bash
docker compose down
```

## Dépendances Python

```
requests
kafka-python
python-dotenv
```
