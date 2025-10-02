#!/usr/bin/env python3
"""
Simple Kafka Producer Example

This script demonstrates how to create a basic Kafka producer
that sends messages to a Kafka topic with proper error handling.
"""

import json
import time
from kafka import KafkaProducer
from kafka.errors import KafkaError


class SimpleProducer:
    def __init__(self, bootstrap_servers=['localhost:9092']):
        """
        Initialize Kafka producer
        
        Args:
            bootstrap_servers (list): List of Kafka broker addresses
        """
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                # Additional producer configs
                acks='all',  # Wait for all replicas to acknowledge
                retries=3,   # Retry failed sends up to 3 times
                batch_size=16384,  # Batch messages for efficiency
                linger_ms=10,      # Wait up to 10ms to batch messages
            )
            print("Kafka producer initialized successfully")
        except Exception as e:
            print(f"Error initializing Kafka producer: {e}")
            raise

    def send_message(self, topic, message, key=None):
        """
        Send a message to a Kafka topic
        
        Args:
            topic (str): The Kafka topic to send to
            message (dict): The message payload
            key (str): Optional message key for partitioning
        """
        try:
            # Send message asynchronously
            future = self.producer.send(topic, value=message, key=key)
            
            # Wait for the send to complete (synchronous)
            record_metadata = future.get(timeout=10)
            
            print(f"Message sent successfully!")
            print(f"  Topic: {record_metadata.topic}")
            print(f"  Partition: {record_metadata.partition}")
            print(f"  Offset: {record_metadata.offset}")
            print(f"  Timestamp: {record_metadata.timestamp}")
            
            return True
            
        except KafkaError as e:
            print(f"Kafka error occurred: {e}")
            return False
        except Exception as e:
            print(f"Unexpected error: {e}")
            return False

    def send_batch_messages(self, topic, messages, keys=None):
        """
        Send multiple messages to a Kafka topic
        
        Args:
            topic (str): The Kafka topic to send to
            messages (list): List of message payloads
            keys (list): Optional list of keys for partitioning
        """
        if keys and len(keys) != len(messages):
            raise ValueError("Number of keys must match number of messages")
        
        successful_sends = 0
        for i, message in enumerate(messages):
            key = keys[i] if keys else None
            if self.send_message(topic, message, key):
                successful_sends += 1
        
        print(f"Batch send complete: {successful_sends}/{len(messages)} messages sent successfully")

    def close(self):
        """Close the producer and flush any remaining messages"""
        try:
            self.producer.flush()  # Ensure all messages are sent
            self.producer.close()
            print("Producer closed successfully")
        except Exception as e:
            print(f"Error closing producer: {e}")


def main():
    """Example usage of the SimpleProducer"""
    
    # Initialize producer
    producer = SimpleProducer()
    
    try:
        # Send a single message
        message = {
            "id": 1,
            "user": "john_doe",
            "action": "login",
            "timestamp": time.time()
        }
        
        producer.send_message("user_events", message, key="user_login")
        
        # Send batch messages
        batch_messages = [
            {"id": 2, "user": "jane_smith", "action": "purchase", "amount": 99.99},
            {"id": 3, "user": "bob_wilson", "action": "logout", "duration": 1800},
            {"id": 4, "user": "alice_brown", "action": "view_product", "product_id": "ABC123"}
        ]
        
        batch_keys = ["purchase", "logout", "view"]
        
        producer.send_batch_messages("user_events", batch_messages, batch_keys)
        
    except KeyboardInterrupt:
        print("\nShutting down producer...")
    except Exception as e:
        print(f"Error in main: {e}")
    finally:
        producer.close()


if __name__ == "__main__":
    main()