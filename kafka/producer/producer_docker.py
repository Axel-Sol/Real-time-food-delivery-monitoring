from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime

# -----------------------------
# Kafka Producer Configuration
# -----------------------------

producer = KafkaProducer(
    bootstrap_servers='kafka:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TOPIC = "food_orders"

# -----------------------------
# Reference Data
# -----------------------------

restaurants = [
    "Pizza Palace",
    "Burger House",
    "Sushi World",
    "Taco Express",
    "Kebab Invaders",
    "Pierogi Empire"
]

# -----------------------------
# Order Lifecycle Simulator
# -----------------------------

while True:

    # Create a new order
    order_id = random.randint(1000, 9999)

    restaurant = random.choice(restaurants)

    courier_id = random.randint(1, 100)

    prep_time = random.randint(5, 25)

    delivery_time = random.randint(10, 60)

    distance_km = round(random.uniform(1, 10), 2)

    amount = round(random.uniform(20, 250), 2)

    base_order = {
        "order_id": order_id,
        "restaurant": restaurant,
        "courier_id": courier_id,
        "prep_time": prep_time,
        "delivery_time_min": delivery_time,
        "distance_km": distance_km,
        "amount": amount
    }

    # -----------------------------------
    # Status 1: received
    # -----------------------------------

    event = {
        **base_order,
        "timestamp": datetime.now().isoformat(),
        "status": "received"
    }

    producer.send(TOPIC, event)
    producer.flush()

    print(event)

    time.sleep(2)

    # -----------------------------------
    # Status 2: preparing
    # -----------------------------------

    event = {
        **base_order,
        "timestamp": datetime.now().isoformat(),
        "status": "preparing"
    }

    producer.send(TOPIC, event)
    producer.flush()

    print(event)

    time.sleep(2)

    # -----------------------------------
    # Decide order outcome
    # -----------------------------------

    outcome = random.choices(
        population=[
            "delivered",     # Order successfully delivered.
            "late",          # Order eventually arrives but misses SLA - Customer complaints; refunds; lower ratings.
            "cancelled",     # The customer cancelled the order - Lost revenue; customer dissatisfaction; restaurant waste.
            "failed",        # Operational failure - System issue; payment issue; courier unavailable.
            "lost"           # Worst-case scenario - Refund required; customer support intervention; restaurant compensation.
        ],
        weights=[85,  # delivered
                 5,   # late
                 4,   # cancelled
                 4,   # failed
                 2],  # lost
        k=1
    )[0]

    # -----------------------------------
    # Cancelled order
    # -----------------------------------

    if outcome == "cancelled":

        event = {
            **base_order,
            "timestamp": datetime.now().isoformat(),
            "status": "cancelled"
        }

        producer.send(TOPIC, event)
        producer.flush()

        print(event)

        time.sleep(2)

        continue
        
    # -----------------------------------
    # Failed order
    # -----------------------------------

    if outcome == "failed":

        event = {
            **base_order,
            "timestamp": datetime.now().isoformat(),
            "status": "failed"
        }

        producer.send(TOPIC, event)
        producer.flush()

        print(event)

        time.sleep(2)

        continue

    # -----------------------------------
    # Out_for_delivery
    # -----------------------------------

    event = {
        **base_order,
        "timestamp": datetime.now().isoformat(),
        "status": "out_for_delivery"
    }

    producer.send(TOPIC, event)
    producer.flush()

    print(event)

    time.sleep(2)

    # -----------------------------------
    # Final status
    # -----------------------------------

    final_status = outcome

    event = {
        **base_order,
        "timestamp": datetime.now().isoformat(),
        "status": final_status
    }

    producer.send(TOPIC, event)
    producer.flush()

    print(event)

    time.sleep(3)