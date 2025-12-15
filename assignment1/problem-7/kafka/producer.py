"""
Kafka Producer for User Events
Sends random user events to the 'user-events' topic
"""
import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic

def create_topic_if_not_exists():
    """Create the user-events topic if it doesn't exist"""
    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=['localhost:9092', 'localhost:9093', 'localhost:9094'],
            client_id='producer-admin'
        )
        
        # Check if topic exists
        existing_topics = admin_client.list_topics()
        
        if 'user-events' not in existing_topics:
            topic = NewTopic(
                name='user-events',
                num_partitions=3,
                replication_factor=3
            )
            admin_client.create_topics(new_topics=[topic], validate_only=False)
            print("Topic 'user-events' created successfully!")
        else:
            print("Topic 'user-events' already exists.")
        
        admin_client.close()
    except Exception as e:
        print(f"Error creating topic: {e}")

def create_producer():
    """Create and return a Kafka producer"""
    return KafkaProducer(
        bootstrap_servers=['localhost:9092', 'localhost:9093', 'localhost:9094'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: str(k).encode('utf-8') if k else None
    )

def generate_user_event():
    """Generate a random user event"""
    events = ['click', 'view', 'purchase', 'login', 'logout']
    user_id = random.randint(1, 1000)
    event = random.choice(events)
    timestamp = datetime.now().isoformat()
    
    return {
        'user_id': user_id,
        'event': event,
        'timestamp': timestamp
    }

def main():
    """Main function to produce messages"""
    print("Starting Kafka Producer...")
    
    # Create topic if it doesn't exist
    create_topic_if_not_exists()
    
    # Wait a bit for topic to be ready
    time.sleep(2)
    
    # Create producer
    producer = create_producer()
    
    try:
        print("Producing messages to 'user-events' topic...")
        print("Press Ctrl+C to stop")
        
        message_count = 0
        while True:
            # Generate event
            event = generate_user_event()
            
            # Send to Kafka
            future = producer.send(
                'user-events',
                key=event['user_id'],
                value=event
            )
            
            # Wait for confirmation
            result = future.get(timeout=10)
            message_count += 1
            
            print(f"[{message_count}] Sent: {event}")
            
            # Wait before sending next message
            time.sleep(1)
            
    except KeyboardInterrupt:
        print(f"\nStopping producer... Total messages sent: {message_count}")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        producer.flush()
        producer.close()
        print("Producer closed.")

if __name__ == "__main__":
    main()
