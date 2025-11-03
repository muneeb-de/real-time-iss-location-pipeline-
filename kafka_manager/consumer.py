import json
import datetime
import logging
from kafka import KafkaConsumer
from config.settings import Config

class ISSDataConsumer:
    """Base consumer class for ISS data."""
    
    def __init__(self, group_id: str):
        self.config = Config()
        self.logger = logging.getLogger(self.config.LOGGER_NAME)
        self.consumer = KafkaConsumer(
            self.config.TOPIC_NAME,
            bootstrap_servers=self.config.KAFKA_BOOTSTRAP_SERVERS,
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            group_id=group_id,
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            consumer_timeout_ms=self.config.CONSUMER_TIMEOUT_MS
        )


class PrintConsumer(ISSDataConsumer):
    """Consumer that prints ISS data to console."""
    
    def __init__(self):
        super().__init__('iss_space_print_consumer')

    def consume_and_print(self):
        """Consume messages and print them to console."""
        try:
            self.logger.info("Starting print consumer")
            timeout = self.config.PRINT_CONSUMER_TIMEOUT
            start_time = datetime.datetime.now()
            
            for data in self.consumer:
                print(f"ISS Location: {data.value}")
                if (datetime.datetime.now() - start_time).total_seconds() > timeout:
                    break
                    
            self.logger.info("Print consumer finished")
        except Exception as e:
            self.logger.critical(f"Exception occurred in print consumer: {e}")
            raise


class LoadConsumer(ISSDataConsumer):
    """Consumer that loads ISS data to Snowflake."""
    
    def __init__(self, snowflake_client):
        super().__init__('iss_space_load_consumer')
        self.snowflake_client = snowflake_client

    def consume_and_load(self):
        """Consume messages and load them to Snowflake."""
        try:
            self.logger.info("Starting load consumer")
            for data in self.consumer:
                self.snowflake_client.insert_data(data.value)
            self.logger.info("Load consumer finished")
        except Exception as e:
            self.logger.critical(f"Exception occurred in load consumer: {e}")
            raise