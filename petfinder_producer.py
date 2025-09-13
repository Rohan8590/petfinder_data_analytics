import time
import sys
import json
import requests
from kafka import KafkaProducer, errors

# ---------- Config ----------
KAFKA_BROKER = "localhost:9092"
TOPIC = "petfinder-animals"
# Petfinder OAuth client credentials 
CLIENT_ID = ""
CLIENT_SECRET = ""

TOKEN_URL = "https://api.petfinder.com/v2/oauth2/token"
ANIMALS_URL = "https://api.petfinder.com/v2/animals"
# ---------- End config ----------

# Step 1: Create Kafka producer with error handling
try:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        retries=5,
    )
    producer.partitions_for(TOPIC)  # confirm broker availability
    print("✅ Connected to Kafka broker at", KAFKA_BROKER)
except errors.NoBrokersAvailable:
    print("❌ Kafka broker not available at", KAFKA_BROKER)
    sys.exit(1)
except Exception as e:
    print("❌ Error connecting to Kafka:", str(e))
    sys.exit(1)


def get_access_token(client_id: str, client_secret: str) -> dict:
    resp = requests.post(
        TOKEN_URL,
        data={
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
        },
        timeout=10,
    )
    resp.raise_for_status()
    data = resp.json()
    access_token = data["access_token"]
    expires_in = data.get("expires_in", 3600)
    return {"access_token": access_token, "expires_at": time.time() + expires_in - 30}


def fetch_animals(access_token: str, page: int = 1, per_page: int = 20) -> dict:
    headers = {"Authorization": f"Bearer {access_token}"}
    params = {"page": page, "limit": per_page}
    resp = requests.get(ANIMALS_URL, headers=headers, params=params, timeout=10)
    resp.raise_for_status()
    return resp.json()


def main():
    try:
        token_info = get_access_token(CLIENT_ID, CLIENT_SECRET)
        access_token = token_info["access_token"]
        token_expires_at = token_info["expires_at"]
        print("✅ Obtained access token (expires at epoch):", int(token_expires_at))
    except Exception as e:
        print("❌ Failed to obtain access token:", str(e))
        sys.exit(1)

    page = 1
    per_page = 20
    total_produced = 0

    try:
        while True:
            if time.time() > token_expires_at:
                print("ℹ️ Token expired or near expiry — refreshing token")
                token_info = get_access_token(CLIENT_ID, CLIENT_SECRET)
                access_token = token_info["access_token"]
                token_expires_at = token_info["expires_at"]

            payload = fetch_animals(access_token, page=page, per_page=per_page)
            animals = payload.get("animals", [])

            if not animals:
                print(f"ℹ️ No animals on page {page}; stopping.")
                break

            for animal in animals:
                try:
                    producer.send(TOPIC, value=animal)
                    # Print the full JSON
                    print("Produced: " + json.dumps(animal))
                    print("-------------------------------------------------------------------------------------------------------")
                    total_produced += 1
                    time.sleep(3)
                except Exception as e:
                    print("❌ Failed to send message to Kafka:", e)

            page += 1
            time.sleep(3)  # wait before fetching next page

        producer.flush()
        print(f"✅ Done. Total messages produced: {total_produced}")

    except requests.HTTPError as he:
        print("❌ HTTP error when calling Petfinder API:", he, getattr(he.response, "text", ""))
    except Exception as e:
        print("❌ Unexpected error:", str(e))
    finally:
        try:
            producer.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
