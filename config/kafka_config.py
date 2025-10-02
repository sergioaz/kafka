"""
Kafka Configuration Settings

This module contains common configuration settings for Kafka producers and consumers.
"""

# Default Kafka broker settings
DEFAULT_BOOTSTRAP_SERVERS = ['localhost:9092']

# Producer configuration
PRODUCER_CONFIG = {
    'bootstrap_servers': DEFAULT_BOOTSTRAP_SERVERS,
    'acks': 'all',
    'retries': 3,
    'batch_size': 16384,
    'linger_ms': 10,
    'buffer_memory': 33554432,
    'max_request_size': 1048576,
}

# Consumer configuration
CONSUMER_CONFIG = {
    'bootstrap_servers': DEFAULT_BOOTSTRAP_SERVERS,
    'auto_offset_reset': 'earliest',
    'enable_auto_commit': True,
    'auto_commit_interval_ms': 5000,
    'session_timeout_ms': 30000,
    'heartbeat_interval_ms': 10000,
    'max_poll_records': 100,
    'fetch_min_bytes': 1,
    'fetch_max_wait_ms': 500,
}

# Topic settings
DEFAULT_TOPICS = {
    'user_events': {
        'partitions': 3,
        'replication_factor': 1,
        'config': {
            'retention.ms': 86400000,  # 24 hours
            'segment.ms': 3600000,     # 1 hour
        }
    },
    'system_logs': {
        'partitions': 1,
        'replication_factor': 1,
        'config': {
            'retention.ms': 604800000,  # 7 days
        }
    }
}

# Environment-specific configurations
ENVIRONMENTS = {
    'local': {
        'bootstrap_servers': ['localhost:9092'],
        'security_protocol': 'PLAINTEXT',
    },
    'development': {
        'bootstrap_servers': ['dev-kafka-1:9092', 'dev-kafka-2:9092'],
        'security_protocol': 'PLAINTEXT',
    },
    'production': {
        'bootstrap_servers': ['prod-kafka-1:9092', 'prod-kafka-2:9092', 'prod-kafka-3:9092'],
        'security_protocol': 'SSL',
        'ssl_check_hostname': True,
        'ssl_cafile': '/path/to/ca-cert',
        'ssl_certfile': '/path/to/client-cert',
        'ssl_keyfile': '/path/to/client-key',
    }
}


def get_producer_config(environment='local', **overrides):
    """
    Get producer configuration for a specific environment
    
    Args:
        environment (str): Environment name ('local', 'development', 'production')
        **overrides: Additional configuration overrides
        
    Returns:
        dict: Producer configuration
    """
    config = PRODUCER_CONFIG.copy()
    config.update(ENVIRONMENTS.get(environment, ENVIRONMENTS['local']))
    config.update(overrides)
    return config


def get_consumer_config(environment='local', **overrides):
    """
    Get consumer configuration for a specific environment
    
    Args:
        environment (str): Environment name ('local', 'development', 'production')
        **overrides: Additional configuration overrides
        
    Returns:
        dict: Consumer configuration
    """
    config = CONSUMER_CONFIG.copy()
    config.update(ENVIRONMENTS.get(environment, ENVIRONMENTS['local']))
    config.update(overrides)
    return config