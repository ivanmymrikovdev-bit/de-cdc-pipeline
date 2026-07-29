import random
import time
from datetime import datetime
import psycopg2

# Canadian Cities
CITIES = ["Toronto", "Vancouver", "Montreal", "Calgary", "Ottawa", "Edmonton"]

DB_CONFIG = {
    "host": "postgres",
    "port": 5432,
    "dbname": "app_db",
    "user": "de_user",
    "password": "de_password",
}

def get_connection(retries=5, delay=2):
    """Establishes connection to Postgres with a retry limit."""
    for attempt in range(1, retries + 1):
        try:
            conn = psycopg2.connect(**DB_CONFIG)
            return conn
        except Exception as e:
            print(f"[{attempt}/{retries}] Waiting for Postgres... Error: {e}")
            if attempt == retries:
                raise RuntimeError("Failed to connect to the database after multiple attempts.")
            time.sleep(delay)

def generate_data(min_orders=5, max_orders=15):
    conn = get_connection()
    cursor = conn.cursor()
    
    # 1. Set the target limit for orders in this batch
    target_orders = random.randint(min_orders, max_orders)
    generated_count = 0

    print(f"Generator started. Target: generate {target_orders} orders.")

    # 2. Exit condition: loop until the target count is reached
    while generated_count < target_orders:
        try:
            # Generate a new order
            user_id = random.randint(1, 3)
            amount = round(random.uniform(100.0, 5000.0), 2)
            cursor.execute(
                "INSERT INTO orders (user_id, amount, created_at) VALUES (%s, %s, %s)",
                (user_id, amount, datetime.now())
            )

            # 20% chance user relocates to another city
            if random.random() < 0.2:
                new_city = random.choice(CITIES)
                cursor.execute(
                    "UPDATE users SET city = %s, updated_at = %s WHERE user_id = %s",
                    (new_city, datetime.now(), user_id)
                )
                print(f"User {user_id} moved to {new_city}")

            conn.commit()
            generated_count += 1
            print(f"[{generated_count}/{target_orders}] Generated order for user {user_id} (${amount})")

        except Exception as e:
            print(f"Error generating record: {e}")
            conn.rollback()
            raise e

    # 3. Target reached: clean up resources and exit
    cursor.close()
    conn.close()
    print(f"Exit condition reached. Generated {generated_count} orders. Exiting...")

if __name__ == "__main__":
    generate_data()