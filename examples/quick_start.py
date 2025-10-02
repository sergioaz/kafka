#!/usr/bin/env python3
"""
Kafka Quick Start Example

This script demonstrates a simple producer-consumer workflow.
Run this after setting up Kafka to test the basic functionality.
"""

import sys
import os
import time
import threading
from datetime import datetime

# Add parent directory to path to import our modules
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from producers.simple_producer import SimpleProducer
from consumers.simple_consumer import SimpleConsumer


def run_producer(topic='quick_start_topic', num_messages=5):
    """
    Run a simple producer that sends test messages
    
    Args:
        topic (str): Topic to send messages to
        num_messages (int): Number of messages to send
    """
    print("Starting producer...")
    producer = SimpleProducer()
    
    try:
        for i in range(num_messages):
            message = {
                'message_id': i + 1,
                'content': f'Hello from producer! Message #{i + 1}',
                'timestamp': datetime.now().isoformat(),
                'sender': 'quick_start_producer'
            }
            
            print(f"Sending message {i + 1}/{num_messages}")
            success = producer.send_message(topic, message, key=f'msg_{i+1}')
            
            if not success:
                print(f"Failed to send message {i + 1}")
                break
                
            # Small delay between messages
            time.sleep(1)
            
        print(f"Producer finished. Sent {num_messages} messages.")
        
    except Exception as e:
        print(f"Producer error: {e}")
    finally:
        producer.close()


def run_consumer(topic='quick_start_topic', max_messages=10):
    """
    Run a simple consumer that reads test messages
    
    Args:
        topic (str): Topic to consume messages from
        max_messages (int): Maximum number of messages to consume
    """
    print("Starting consumer...")
    
    class QuickStartConsumer(SimpleConsumer):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.message_count = 0
            self.max_messages = max_messages
        
        def process_message(self, message):
            self.message_count += 1
            print(f"\n--- Message {self.message_count} ---")
            print(f"Key: {message.key}")
            print(f"Value: {message.value}")
            print(f"Topic: {message.topic}")
            print(f"Partition: {message.partition}")
            print(f"Offset: {message.offset}")
            print("-" * 30)
            
            # Stop after max messages
            if self.message_count >= self.max_messages:
                print(f"Reached maximum messages ({self.max_messages}). Stopping consumer.")
                self.running = False
    
    consumer = QuickStartConsumer(
        topics=[topic],
        group_id='quick_start_consumer_group'
    )
    
    try:
        consumer.consume_messages(timeout_ms=2000)
    except Exception as e:
        print(f"Consumer error: {e}")
    finally:
        consumer.close()


def run_interactive_demo():
    """Run an interactive demo where user can choose actions"""
    topic = 'quick_start_topic'
    
    print("=" * 60)
    print("KAFKA QUICK START DEMO")
    print("=" * 60)
    print(f"Topic: {topic}")
    print()
    
    while True:
        print("Choose an option:")
        print("1. Send messages (Producer)")
        print("2. Consume messages (Consumer)")
        print("3. Send and consume simultaneously")
        print("4. Exit")
        
        choice = input("\nEnter your choice (1-4): ").strip()
        
        if choice == '1':
            num_msgs = input("Number of messages to send (default: 5): ").strip()
            num_msgs = int(num_msgs) if num_msgs.isdigit() else 5
            run_producer(topic, num_msgs)
            
        elif choice == '2':
            max_msgs = input("Maximum messages to consume (default: 10): ").strip()
            max_msgs = int(max_msgs) if max_msgs.isdigit() else 10
            run_consumer(topic, max_msgs)
            
        elif choice == '3':
            print("Starting producer and consumer simultaneously...")
            
            # Start consumer in a separate thread
            consumer_thread = threading.Thread(
                target=run_consumer, 
                args=(topic, 10)
            )
            consumer_thread.start()
            
            # Wait a bit for consumer to start
            time.sleep(2)
            
            # Run producer in main thread
            run_producer(topic, 5)
            
            # Wait for consumer thread to finish
            consumer_thread.join()
            
        elif choice == '4':
            print("Goodbye!")
            break
            
        else:
            print("Invalid choice. Please try again.")
        
        print("\n" + "=" * 60 + "\n")


def main():
    """Main function"""
    print("Kafka Quick Start Example")
    print("=" * 40)
    
    # Check if we have command line arguments
    if len(sys.argv) > 1:
        command = sys.argv[1].lower()
        
        if command == 'producer':
            num_messages = int(sys.argv[2]) if len(sys.argv) > 2 else 5
            run_producer(num_messages=num_messages)
            
        elif command == 'consumer':
            max_messages = int(sys.argv[2]) if len(sys.argv) > 2 else 10
            run_consumer(max_messages=max_messages)
            
        else:
            print(f"Unknown command: {command}")
            print("Usage: python quick_start.py [producer|consumer] [count]")
            
    else:
        # Run interactive demo
        run_interactive_demo()


if __name__ == "__main__":
    main()