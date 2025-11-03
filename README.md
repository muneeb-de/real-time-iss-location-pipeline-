# 🛰️ Real-Time ISS Location Streaming Pipeline

A real-time data streaming project that captures, processes, and stores live International Space Station (ISS) location data.
This pipeline uses Apache Kafka for real-time data ingestion, Snowflake as a cloud data warehouse, and a modular Python-based architecture for scalability.

---

- Python 🐍
- Apache Kafka for real-time streaming
- Snowflake for cloud data warehousing
- REST API (ISS live location data)
- Jupyter Notebook for monitoring and demonstration

1. Data Extraction (Producer)
   • A Kafka producer fetches live ISS location data from a public API.
   • The data is serialized and sent to a Kafka topic.

2. Data Processing (Consumer)
   • A Kafka consumer reads incoming messages in real-time.
   • Messages are cleaned, structured, and prepared for ingestion.

3. Data Loading (Snowflake Client)
   • Processed data is loaded into Snowflake tables.
   • Schema designed for querying time-series data.

4. Monitoring and Analysis
   • Data visualization and analysis performed via Jupyter Notebook.


- Real-time data ingestion using Kafka Producer/Consumer
- Modular and scalable Python architecture
- Seamless integration with Snowflake for storage and querying
- Handles API rate limits and message serialization
- Demonstrates end-to-end data streaming pipeline design

# 1. Clone the Repository
git clone https://github.com/muneeb-de/real-time-iss-location-pipeline.git
cd ISS_TRACKER

# 2. Install Dependencies
pip install -r requirements.txt

# 3. Start Kafka
zookeeper-server-start.sh config/zookeeper.properties
kafka-server-start.sh config/server.properties

# 4. Run the Producer
python kafka_manager/producer.py

# 5. Run the Consumer
python kafka_manager/consumer.py

# 6. Load Data to Snowflake
python data_processor/snowflake_client.py


## 📂 Project Structure

```text
ISS_TRACKER/
├── config/
│   └── settings.py
│
├── data_processor/
│   ├── __init__.py
│   ├── api_client.py
│   └── snowflake_client.py
│
├── kafka_manager/
│   ├── __init__.py
│   ├── consumer.py
│   ├── producer.py
│   └── topic_manager.py
│
└── main.ipynb
