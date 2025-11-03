import json
import logging
from kafka import KafkaProducer
from config.settings import Config

class ISSDataProducer:
    """Produces ISS data to Kafka topic."""
    
    def __init__(self):
        self.config = Config()
        self.logger = logging.getLogger(self.config.LOGGER_NAME)
        self.producer = KafkaProducer(
            bootstrap_servers=self.config.KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )

    def produce_event(self, event_dict: dict):
        """Produce an event to Kafka topic."""
        try:
            self.logger.info(f"Producing event to topic: {self.config.TOPIC_NAME}")
            self.producer.send(self.config.TOPIC_NAME, event_dict)
            self.producer.flush()
            self.logger.info("Event produced successfully")
        except Exception as e:
            self.logger.critical(f"Exception occurred while producing event: {e}")
            raise