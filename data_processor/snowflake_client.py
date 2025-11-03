import logging
from snowflake.snowpark import Session
from config.settings import Config

class SnowflakeClient:
    """Client for Snowflake database operations."""
    
    def __init__(self):
        self.config = Config()
        self.logger = logging.getLogger(self.config.LOGGER_NAME)
        self.session = None

    def connect(self):
        """Establish connection to Snowflake."""
        try:
            self.logger.info("Connecting to Snowflake")
            self.session = Session.builder.configs({
                "user": self.config.DB_USER,
                "password": self.config.DB_PASSWORD,
                "account": self.config.DB_ACCOUNT,
                "warehouse": self.config.DB_WAREHOUSE,
                "database": self.config.DB_DATABASE_NAME,
                "schema": self.config.DB_SCHEMA_NAME,
                "role": self.config.DB_ROLE_NAME
            }).create()
            self.logger.info("Successfully connected to Snowflake")
        except Exception as e:
            self.logger.critical(f"Exception occurred while connecting to Snowflake: {e}")
            raise

    def disconnect(self):
        """Close Snowflake connection."""
        if self.session:
            self.session.close()
            self.logger.info("Snowflake connection closed")

    def table_exists(self) -> bool:
        """Check if the table exists in Snowflake."""
        try:
            query = f"""
            SELECT COUNT(*)
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_SCHEMA = '{self.config.DB_SCHEMA_NAME.upper()}'
            AND TABLE_NAME = '{self.config.DB_TABLE_NAME.lower()}'
            """
            result = self.session.sql(query).collect()
            exists = result[0][0] > 0
            self.logger.info(f"Table exists check: {exists}")
            return exists
        except Exception as e:
            self.logger.critical(f"Exception occurred while checking table existence: {e}")
            return False

    def create_table(self):
        """Create the ISS location table in Snowflake."""
        try:
            self.logger.info(f"Creating table: {self.config.DB_TABLE_NAME}")
            create_query = f"""
            CREATE TABLE "{self.config.DB_DATABASE_NAME.upper()}"."{self.config.DB_SCHEMA_NAME.upper()}"."{self.config.DB_TABLE_NAME.lower()}"(
                message varchar(10),
                longitude float,
                latitude float,
                timestamp datetime
            )
            """
            self.session.sql(create_query).collect()
            self.logger.info(f"Table '{self.config.DB_TABLE_NAME}' successfully created")
        except Exception as e:
            self.logger.critical(f"Exception occurred while creating table: {e}")
            raise

    def insert_data(self, data: dict):
        """Insert data into Snowflake table."""
        try:
            # Ensure table exists
            if not self.table_exists():
                self.create_table()

            self.logger.info(f"Inserting data into table: {self.config.DB_TABLE_NAME}")
            insert_query = f"""
            INSERT INTO "{self.config.DB_DATABASE_NAME.upper()}"."{self.config.DB_SCHEMA_NAME.upper()}"."{self.config.DB_TABLE_NAME.lower()}" (
                message, longitude, latitude, timestamp
            ) VALUES (
                '{data['message']}',
                '{data['longitude']}',
                '{data['latitude']}',
                '{data['timestamp']}'
            )
            """
            self.session.sql(insert_query).collect()
            self.logger.info("Data successfully inserted into Snowflake")
        except Exception as e:
            self.logger.critical(f"Exception occurred while inserting data: {e}")
            raise