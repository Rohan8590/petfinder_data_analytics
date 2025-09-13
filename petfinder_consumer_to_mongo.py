from kafka import KafkaConsumer, errors
from pymongo import MongoClient
from datetime import datetime, timezone
import json
import sys
import re

# If you don't have python-dateutil installed, run: pip install python-dateutil
from dateutil import parser as date_parser

# Kafka configuration
KAFKA_BROKER = 'localhost:9092'
TOPIC = 'petfinder-animals'
GROUP_ID = 'petfinder-consumer-group'

# MongoDB configuration
MONGO_URI = ''
DB_NAME = 'petfinder_data_consumer'
COLLECTION_NAME = 'animals'
ALERTS_COLLECTION = 'alerts'

def parse_datetime(s):
    if not s:
        return None
    # Try dateutil first (handles most ISO formats and offsets)
    try:
        dt = date_parser.isoparse(s)
        # Ensure timezone-aware: if parsed naive, assume UTC
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except Exception:
        pass

    # Fallback: try inserting colon in timezone offset (e.g. +0000 -> +00:00)
    try:
        m = re.search(r'([+-]\d{2})(\d{2})$', s)
        if m:
            s_fixed = s[:-5] + m.group(1) + ':' + m.group(2)
            try:
                dt = datetime.fromisoformat(s_fixed)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                return dt
            except Exception:
                pass
    except Exception:
        pass

    # Final fallback: try fromisoformat directly (may raise)
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except Exception:
        return None

# Step 1: Connect to MongoDB
try:
    mongo_client = MongoClient(MONGO_URI)
    db = mongo_client[DB_NAME]
    animals_collection = db[COLLECTION_NAME]
    alerts_collection = db[ALERTS_COLLECTION]
    print("✅ Connected to MongoDB at", MONGO_URI)
except Exception as e:
    print("❌ Error connecting to MongoDB:", str(e))
    sys.exit(1)

# Step 2: Create Kafka consumer
try:
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id=GROUP_ID,
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode('utf-8'))
    )
    print("✅ Connected to Kafka broker at", KAFKA_BROKER)
except errors.NoBrokersAvailable:
    print("❌ Kafka broker not available at", KAFKA_BROKER)
    sys.exit(1)
except Exception as e:
    print("❌ Error connecting to Kafka:", str(e))
    sys.exit(1)

# Step 3: Consume and insert into MongoDB
print(f"📡 Listening to topic: {TOPIC}")
try:
    for message in consumer:
        animal_data = message.value

        # Convert string timestamps to datetime objects for MongoDB Date storage
        for field in ["status_changed_at", "published_at"]:
            if field in animal_data and animal_data[field]:
                parsed = parse_datetime(animal_data[field])
                if parsed:
                    animal_data[field] = parsed
                else:
                    # keep original string if parsing fails, and log a warning
                    print(f"⚠️ Warning: could not parse {field}: {animal_data[field]}")

        # Insert into animals collection (dates will be stored as BSON Date if they are datetime objects)
        animals_collection.insert_one(animal_data)

        print(f"✅ Inserted into animals: id={animal_data.get('id')}, name={animal_data.get('name')}")
        print("-------------------------------------------------------------------------------------------------------")

        # Safely fetch attributes
        spayed_neutered = animal_data.get("attributes", {}).get("spayed_neutered", False)
        declawed = animal_data.get("attributes", {}).get("declawed", False)

        # If not neutered and not declawed -> create & save an alert
        if not spayed_neutered and not declawed:
            animal_id = animal_data.get("id")
            name = animal_data.get("name")
            org_id = animal_data.get("organization_id")
            status = animal_data.get("status")
            published_at = animal_data.get("published_at")  # already converted if parse succeeded
            url = animal_data.get("url")

            alert_msg = f"**************ALERT 🚨: Animal {name!s} (id={animal_id}) has neither been neutered, nor declawed.**************"
            print(alert_msg)

            alert_doc = {
                "timestamp": datetime.now(timezone.utc),  # store as datetime
                "animal_id": animal_id,
                "name": name,
                "organization_id": org_id,
                "status": status,
                "published_at": published_at,  # datetime or original string if parse failed
                "url": url,
                "special_needs": True,
                "message": alert_msg
            }
            alerts_collection.insert_one(alert_doc)
            print("✅ Alert inserted into alerts collection.")
            print("-------------------------------------------------------------------------------------------------------")

except KeyboardInterrupt:
    print("\n🛑 Consumer stopped manually.")
except Exception as e:
    print("❌ Error while consuming/inserting:", str(e))
finally:
    try:
        consumer.close()
    except Exception:
        pass
    try:
        mongo_client.close()
    except Exception:
        pass
