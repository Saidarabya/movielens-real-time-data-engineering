
import csv
import json
import time
from pathlib import Path
from kafka import KafkaProducer

# Chemin du fichier MovieLens
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_FILE = BASE_DIR / "data" / "ratings.csv"

# Connexion à Kafka
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

def produce_ratings():
    print("Demarrage du Producer MovieLens...")

    with open(DATA_FILE, "r", encoding="utf-8") as file:
        reader = csv.DictReader(file)

        for row in reader:
            rating = {
                "userId": int(row["userId"]),
                "movieId": int(row["movieId"]),
                "rating": float(row["rating"]),
                "timestamp": int(row["timestamp"])
            }

            # Envoyer le message vers Kafka
            producer.send("movie-ratings", value=rating)

            print("Message envoye :", rating)

            time.sleep(0.1)

    producer.flush()
    producer.close()

    print("Fin de la production des donnees.")

if __name__ == "__main__":
    produce_ratings()
