import datetime
import requests
import logging
from config.settings import Config

class ISSAPIClient:
    """Client for fetching ISS data from the API."""
    
    def __init__(self):
        self.config = Config()
        self.logger = logging.getLogger(self.config.LOGGER_NAME)

    def get_realtime_location(self) -> dict:
        """Fetch realtime ISS location data."""
        try:
            self.logger.info("Fetching data from ISS API")
            
            if not self.config.ISS_API_URL:
                self.logger.warning("ISS API URL is empty")
                return {}
                
            response = requests.get(self.config.ISS_API_URL, timeout=120)
            
            if response.status_code == 200:
                self.logger.info("Successfully fetched data from ISS API")
                data = response.json()
                
                message = data.get('message', 'fail')
                longitude = data['iss_position'].get('longitude', 0.0000)
                latitude = data['iss_position'].get('latitude', 0.0000)
                timestamp = datetime.datetime.utcfromtimestamp(
                    data.get('timestamp', '0000-00-00 00:00:00')
                ).strftime('%Y-%m-%d %H:%M:%S')
                
                iss_dict = {
                    'message': message,
                    'longitude': longitude,
                    'latitude': latitude,
                    'timestamp': timestamp
                }
                
                return iss_dict
            else:
                self.logger.error(f"API request failed with status code: {response.status_code}")
                return {}
                
        except Exception as e:
            self.logger.critical(f"Exception occurred while fetching ISS data: {e}")
            return {}