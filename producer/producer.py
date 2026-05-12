import json
import time
import random
from datetime import datetime
from faker import Faker
from kafka import KafkaProducer

fake = Faker('en_IN')  # Indian locale — fits your Hyderabad context!

KAFKA_TOPIC = 'orders'
KAFKA_SERVER = 'localhost:9092'

producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

PRODUCTS = [
    {'name': 'Laptop', 'category': 'Electronics', 'price': 75000},
    {'name': 'Phone', 'category': 'Electronics', 'price': 25000},
    {'name': 'Headphones', 'category': 'Electronics', 'price': 3000},
    {'name': 'T-Shirt', 'category': 'Clothing', 'price': 599},
    {'name': 'Jeans', 'category': 'Clothing', 'price': 1499},
    {'name': 'Rice 5kg', 'category': 'Grocery', 'price': 350},
    {'name': 'Olive Oil', 'category': 'Grocery', 'price': 800},
    {'name': 'Novel', 'category': 'Books', 'price': 299},
]

CITIES = ['Hyderabad', 'Mumbai', 'Bangalore', 'Delhi', 'Chennai', 'Pune', 'Kolkata']
STATUSES = ['placed', 'confirmed', 'shipped']

def generate_order():
    product = random.choice(PRODUCTS)
    quantity = random.randint(1, 5)
    return {
        'order_id': fake.uuid4(),
        'customer_name': fake.name(),
        'customer_email': fake.email(),
        'product_name': product['name'],
        'category': product['category'],
        'quantity': quantity,
        'unit_price': product['price'],
        'total_amount': product['price'] * quantity,
        'city': random.choice(CITIES),
        'status': random.choice(STATUSES),
        'order_timestamp': datetime.now().isoformat()
    }

print("Producer started — sending orders to Kafka every second...")
print("Press Ctrl+C to stop.\n")

order_count = 0
while True:
    order = generate_order()
    producer.send(KAFKA_TOPIC, value=order)
    order_count += 1
    print(f"[Order #{order_count}] {order['product_name']} x{order['quantity']} | "
          f"{order['city']} | Rs.{order['total_amount']:,} | {order['status']}")
    time.sleep(1)