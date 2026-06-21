"""
E-Commerce Event Generator
============================
Generates realistic e-commerce events (page_view, add_to_cart, purchase)
and publishes them to Kafka for downstream stream processing.

Runs LOCALLY: python generator/event_generator.py
"""

import json
import random
import sys
import time
import uuid
from datetime import datetime, timezone

from pathlib import Path

from dotenv import load_dotenv
import os

from faker import Faker
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable, KafkaError

# =============================================================================
# Configuration - Load credentials from project root .env file
# Local generator must use localhost:9092 (host -> Kafka PLAINTEXT listener)
# =============================================================================
PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "ecommerce-events")

# Event type weights: 70% page_view, 20% add_to_cart, 10% purchase
EVENT_TYPES = ["page_view", "add_to_cart", "purchase"]
EVENT_WEIGHTS = [0.70, 0.20, 0.10]

# 5 product categories
CATEGORIES = ["Electronics", "Clothing", "Books", "Home", "Sports"]

# 20 realistic products spread across categories with realistic prices
PRODUCTS = [
    {"product_id": "P001", "product_name": "Wireless Bluetooth Headphones", "category": "Electronics", "price": 79.99},
    {"product_id": "P002", "product_name": "4K Smart TV 55 inch", "category": "Electronics", "price": 549.99},
    {"product_id": "P003", "product_name": "USB-C Laptop Charger", "category": "Electronics", "price": 34.99},
    {"product_id": "P004", "product_name": "Mechanical Gaming Keyboard", "category": "Electronics", "price": 129.99},
    {"product_id": "P005", "product_name": "Fitness Smartwatch", "category": "Electronics", "price": 199.99},
    {"product_id": "P006", "product_name": "Classic Denim Jacket", "category": "Clothing", "price": 59.99},
    {"product_id": "P007", "product_name": "Running Sneakers", "category": "Clothing", "price": 89.99},
    {"product_id": "P008", "product_name": "Cotton T-Shirt Pack", "category": "Clothing", "price": 24.99},
    {"product_id": "P009", "product_name": "Wool Winter Sweater", "category": "Clothing", "price": 69.99},
    {"product_id": "P010", "product_name": "Data Science Handbook", "category": "Books", "price": 44.99},
    {"product_id": "P011", "product_name": "Python Programming Guide", "category": "Books", "price": 39.99},
    {"product_id": "P012", "product_name": "The Art of War", "category": "Books", "price": 14.99},
    {"product_id": "P013", "product_name": "Machine Learning Basics", "category": "Books", "price": 49.99},
    {"product_id": "P014", "product_name": "Ceramic Coffee Mug Set", "category": "Home", "price": 29.99},
    {"product_id": "P015", "product_name": "Memory Foam Pillow", "category": "Home", "price": 39.99},
    {"product_id": "P016", "product_name": "LED Desk Lamp", "category": "Home", "price": 34.99},
    {"product_id": "P017", "product_name": "Non-Stick Cookware Set", "category": "Home", "price": 119.99},
    {"product_id": "P018", "product_name": "Yoga Mat Premium", "category": "Sports", "price": 29.99},
    {"product_id": "P019", "product_name": "Adjustable Dumbbells", "category": "Sports", "price": 149.99},
    {"product_id": "P020", "product_name": "Camping Tent 4-Person", "category": "Sports", "price": 179.99},
]

# Faker instance for generating realistic user IDs
fake = Faker()


def create_kafka_producer(max_retries: int = 10, retry_delay: int = 5) -> KafkaProducer:
    """
    Create a Kafka producer with retry logic for connection failures.
    Waits for Kafka to become available after docker-compose startup.
    """
    for attempt in range(1, max_retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks="all",
                retries=3,
                request_timeout_ms=30000,
            )
            print(f"[OK] Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
            return producer
        except NoBrokersAvailable:
            print(
                f"[WARN] Kafka not available (attempt {attempt}/{max_retries}). "
                f"Retrying in {retry_delay}s..."
            )
            time.sleep(retry_delay)
        except KafkaError as exc:
            print(f"[ERROR] Kafka connection error: {exc}. Retrying in {retry_delay}s...")
            time.sleep(retry_delay)

    print("[FATAL] Could not connect to Kafka. Ensure docker-compose is running.")
    sys.exit(1)


def generate_event() -> dict:
    """
    Generate a single e-commerce event with weighted event type distribution.
    Each event includes user_id, event_type, product details, and timestamp.
    """
    product = random.choice(PRODUCTS)
    event_type = random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS, k=1)[0]

    # Quantity only applies to purchase events (1-3 items)
    quantity = random.randint(1, 3) if event_type == "purchase" else 0

    event = {
        "user_id": str(uuid.uuid4()),
        "event_type": event_type,
        "product_id": product["product_id"],
        "product_name": product["product_name"],
        "category": product["category"],
        "price": product["price"],
        "quantity": quantity,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    return event


def send_event(producer: KafkaProducer, event: dict) -> None:
    """
    Send a single event to Kafka and print it to the console.
    Includes error handling for send failures.
    """
    try:
        future = producer.send(
            KAFKA_TOPIC,
            key=event["user_id"],
            value=event,
        )
        # Block until the message is acknowledged
        future.get(timeout=10)
        print(
            f"[EVENT] {event['event_type']:12s} | "
            f"user={event['user_id'][:8]}... | "
            f"product={event['product_name'][:30]:30s} | "
            f"${event['price']:.2f} | "
            f"qty={event['quantity']}"
        )
    except KafkaError as exc:
        print(f"[ERROR] Failed to send event: {exc}")
        raise


def run_generator() -> None:
    """
    Main loop: continuously generate and send events with random delay.
    Reconnects to Kafka if the connection is lost.
    """
    print("=" * 70)
    print("E-Commerce Event Generator")
    print(f"Kafka: {KAFKA_BOOTSTRAP_SERVERS} | Topic: {KAFKA_TOPIC}")
    print("Press Ctrl+C to stop")
    print("=" * 70)

    producer = create_kafka_producer()

    try:
        while True:
            event = generate_event()
            try:
                send_event(producer, event)
            except KafkaError:
                # Reconnect on send failure
                print("[WARN] Reconnecting to Kafka...")
                producer.close()
                producer = create_kafka_producer()
                send_event(producer, event)

            # Random delay between 0.1 and 0.5 seconds
            time.sleep(random.uniform(0.1, 0.5))

    except KeyboardInterrupt:
        print("\n[INFO] Generator stopped by user.")
    finally:
        producer.close()
        print("[INFO] Kafka producer closed.")


if __name__ == "__main__":
    run_generator()
