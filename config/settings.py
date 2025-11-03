import os

class Config:
    """Configuration class for ISS tracker application."""
    
    # Database Configuration
    DB_USER = 'aenamaryam'
    DB_PASSWORD = 'Snowflake_0299'
    DB_ACCOUNT = 'vm21791.eu-central-1'
    DB_WAREHOUSE = 'COMPUTE_WH'
    DB_DATABASE_NAME = 'TRAINING_DB'
    DB_SCHEMA_NAME = 'TRAINING_SC'
    DB_ROLE_NAME = 'ACCOUNTADMIN'
    DB_TABLE_NAME = 'iss_realtime_location'
    
    # API Configuration
    ISS_API_URL = "http://api.open-notify.org/iss-now.json"
    
    # Kafka Configuration
    KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
    TOPIC_NAME = 'iss_realtime_location'
    
    # Application Settings
    LOGGER_NAME = "ISS_IN_SPACE"
    CONSUMER_TIMEOUT_MS = 2000
    PRINT_CONSUMER_TIMEOUT = 5