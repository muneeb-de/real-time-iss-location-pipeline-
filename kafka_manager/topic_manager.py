import logging
from kafka.admin import KafkaAdminClient, NewTopic
from config.settings import Config

class KafkaTopicManager:
    """Manages Kafka topics creation and validation."""
    
    def __init__(self):
        self.config = Config()
        self.logger = logging.getLogger(self.config.LOGGER_NAME)
        self.admin_client = KafkaAdminClient(
            bootstrap_servers=self.config.KAFKA_BOOTSTRAP_SERVERS,
            client_id="iss_topic_manager"
        )

    def topic_exists(self) -> bool:
        """Check if the topic already exists."""
        try:
            self.logger.info("Checking if topic exists")
            topics = self.admin_client.list_topics()
            exists = self.config.TOPIC_NAME in topics
            if exists:
                self.logger.warning(f"Topic '{self.config.TOPIC_NAME}' already exists")
            else:
                self.logger.info(f"Topic '{self.config.TOPIC_NAME}' does not exist")
            return exists
        except Exception as e:
            self.logger.critical(f"Exception occurred while checking topic: {e}")
            return False

    def create_topic(self):
        """Create the Kafka topic."""
        try:
            self.logger.info(f"Creating topic: {self.config.TOPIC_NAME}")
            new_topic = NewTopic(
                name=self.config.TOPIC_NAME,
                num_partitions=3,
                replication_factor=1
            )
            self.admin_client.create_topics(new_topics=[new_topic], validate_only=False)
            self.logger.info(f"Topic '{self.config.TOPIC_NAME}' successfully created")
        except Exception as e:
            self.logger.critical(f"Exception occurred while creating topic: {e}")
            raise

    def ensure_topic_exists(self):
        """Ensure the topic exists, create if it doesn't."""
        if not self.topic_exists():
            self.create_topic()