#!/usr/bin/env python3
"""
Simple Kafka Consumer Example

This script demonstrates how to create a basic Kafka consumer
that reads messages from a Kafka topic with proper error handling.
"""

import json
import signal
import sys
from kafka import KafkaConsumer
from kafka.errors import KafkaError


class SimpleConsumer:
    def __init__(self, topics, bootstrap_servers=['localhost:9092'], group_id='my-consumer-group'):
        """
        Initialize Kafka consumer
        
        Args:
            topics (list or str): Topic(s) to subscribe to
            bootstrap_servers (list): List of Kafka broker addresses
            group_id (str): Consumer group ID
        """
        self.topics = topics if isinstance(topics, list) else [topics]
        self.running = True
        
        try:
            self.consumer = KafkaConsumer(
                *self.topics,
                bootstrap_servers=bootstrap_servers,
                group_id=group_id,
                value_deserializer=self._deserialize_json,
                key_deserializer=lambda k: k.decode('utf-8') if k else None,
                # Consumer configuration
                auto_offset_reset='earliest',  # Start reading from beginning if no offset
                enable_auto_commit=True,       # Automatically commit offsets
                auto_commit_interval_ms=5000,  # Commit every 5 seconds
                session_timeout_ms=30000,      # Session timeout
                heartbeat_interval_ms=10000,   # Heartbeat interval
                max_poll_records=100,          # Max records per poll
            )
            print(f"Kafka consumer initialized successfully")
            print(f"Subscribed to topics: {self.topics}")
            print(f"Consumer group: {group_id}")
            
        except Exception as e:
            print(f"Error initializing Kafka consumer: {e}")
            raise

    def _deserialize_json(self, value):
        """Deserialize JSON value with error handling"""
        if value is None:
            return None
        try:
            return json.loads(value.decode('utf-8'))
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            print(f"Error deserializing message: {e}")
            return value.decode('utf-8', errors='replace')

    def process_message(self, message):
        """
        Process a received message. Override this method for custom processing.
        
        Args:
            message: The Kafka message object
        """
        print("=" * 50)
        print(f"Received message:")
        print(f"  Topic: {message.topic}")
        print(f"  Partition: {message.partition}")
        print(f"  Offset: {message.offset}")
        print(f"  Key: {message.key}")
        print(f"  Value: {message.value}")
        print(f"  Timestamp: {message.timestamp}")
        print("=" * 50)

    def consume_messages(self, timeout_ms=1000):
        """
        Start consuming messages from subscribed topics
        
        Args:
            timeout_ms (int): Poll timeout in milliseconds
        """
        print("Starting message consumption...")
        print("Press Ctrl+C to stop")
        
        try:
            while self.running:
                # Poll for new messages
                message_batch = self.consumer.poll(timeout_ms=timeout_ms)
                
                if not message_batch:
                    continue
                
                # Process messages from each topic partition
                for topic_partition, messages in message_batch.items():
                    for message in messages:
                        try:
                            self.process_message(message)
                        except Exception as e:
                            print(f"Error processing message: {e}")
                            print(f"Message: {message}")
                            
        except KeyboardInterrupt:
            print("\nReceived interrupt signal, shutting down consumer...")
        except KafkaError as e:
            print(f"Kafka error occurred: {e}")
        except Exception as e:
            print(f"Unexpected error: {e}")
        finally:
            self.close()

    def consume_single_message(self, timeout_ms=10000):
        """
        Consume a single message and return it
        
        Args:
            timeout_ms (int): Timeout for waiting for a message
            
        Returns:
            The consumed message or None if timeout
        """
        try:
            message_batch = self.consumer.poll(timeout_ms=timeout_ms, max_records=1)
            
            for topic_partition, messages in message_batch.items():
                if messages:
                    return messages[0]
            
            print("No message received within timeout period")
            return None
            
        except Exception as e:
            print(f"Error consuming single message: {e}")
            return None

    def get_consumer_info(self):
        """Get information about the consumer and its subscriptions"""
        try:
            assignment = self.consumer.assignment()
            subscription = self.consumer.subscription()
            
            print(f"Consumer Group: {self.consumer.config.get('group_id')}")
            print(f"Subscribed Topics: {list(subscription)}")
            print(f"Assigned Partitions: {list(assignment)}")
            
            # Get current offsets for assigned partitions
            if assignment:
                committed_offsets = self.consumer.committed(*assignment)
                position_offsets = {tp: self.consumer.position(tp) for tp in assignment}
                
                print("Current Offsets:")
                for tp in assignment:
                    committed = committed_offsets.get(tp, "None")
                    position = position_offsets.get(tp, "None")
                    print(f"  {tp.topic}[{tp.partition}]: committed={committed}, position={position}")
                    
        except Exception as e:
            print(f"Error getting consumer info: {e}")

    def seek_to_beginning(self):
        """Seek to the beginning of all assigned partitions"""
        try:
            self.consumer.seek_to_beginning()
            print("Seeked to beginning of all assigned partitions")
        except Exception as e:
            print(f"Error seeking to beginning: {e}")

    def seek_to_end(self):
        """Seek to the end of all assigned partitions"""
        try:
            self.consumer.seek_to_end()
            print("Seeked to end of all assigned partitions")
        except Exception as e:
            print(f"Error seeking to end: {e}")

    def close(self):
        """Close the consumer"""
        try:
            self.running = False
            self.consumer.close()
            print("Consumer closed successfully")
        except Exception as e:
            print(f"Error closing consumer: {e}")


class CustomMessageConsumer(SimpleConsumer):
    """Example of a custom consumer with specialized message processing"""
    
    def process_message(self, message):
        """Custom message processing logic"""
        value = message.value
        
        if isinstance(value, dict):
            # Process structured messages
            message_type = value.get('action', 'unknown')
            user = value.get('user', 'anonymous')
            
            print(f"Processing {message_type} event from user {user}")
            
            if message_type == 'purchase':
                amount = value.get('amount', 0)
                print(f"  Purchase amount: ${amount}")
                
            elif message_type == 'login':
                timestamp = value.get('timestamp', 0)
                print(f"  Login time: {timestamp}")
                
            elif message_type == 'logout':
                duration = value.get('duration', 0)
                print(f"  Session duration: {duration} seconds")
                
        else:
            print(f"Received unstructured message: {value}")


def main():
    """Example usage of the SimpleConsumer"""
    
    # Setup signal handler for graceful shutdown
    def signal_handler(sig, frame):
        print("\nShutting down consumer...")
        if 'consumer' in locals():
            consumer.close()
        sys.exit(0)
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    try:
        # Create consumer instance
        consumer = SimpleConsumer(
            topics=['user_events'],
            group_id='kafka-learning-group'
        )
        
        # Show consumer information
        consumer.get_consumer_info()
        
        # Start consuming messages
        consumer.consume_messages()
        
    except Exception as e:
        print(f"Error in main: {e}")


def custom_consumer_example():
    """Example using the custom consumer"""
    try:
        consumer = CustomMessageConsumer(
            topics=['user_events'],
            group_id='custom-consumer-group'
        )
        
        print("Starting custom consumer...")
        consumer.consume_messages()
        
    except Exception as e:
        print(f"Error in custom consumer: {e}")


if __name__ == "__main__":
    # Run the basic consumer example
    main()
    
    # Uncomment to run the custom consumer example instead
    # custom_consumer_example()