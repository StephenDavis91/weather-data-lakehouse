import requests
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import datetime
import logging
import os
import time
from typing import List, Optional
from concurrent.futures import ThreadPoolExecutor, as_completed

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class NOAAWeatherExtractor:
    """
    Extracts weather data from NOAA API and saves to parquet files.
    Includes rate limiting and error handling for large-scale extraction.
    """
    
    # All 50 US states + DC
    ALL_US_STATES = [
        'AL', 'AK', 'AZ', 'AR', 'CA', 'CO', 'CT', 'DE', 'FL', 'GA',
        'HI', 'ID', 'IL', 'IN', 'IA', 'KS', 'KY', 'LA', 'ME', 'MD',
        'MA', 'MI', 'MN', 'MS', 'MO', 'MT', 'NE', 'NV', 'NH', 'NJ',
        'NM', 'NY', 'NC', 'ND', 'OH', 'OK', 'OR', 'PA', 'RI', 'SC',
        'SD', 'TN', 'TX', 'UT', 'VT', 'VA', 'WA', 'WV', 'WI', 'WY', 'DC'
    ]
    
    def __init__(self, output_path: str, request_delay: float = 0.5):
        self.base_url = "https://api.weather.gov"
        self.headers = {
            'User-Agent': '(WeatherDataLakehouse, contact@example.com)',
            'Accept': 'application/json'
        }
        self.output_path = output_path
        self.request_delay = request_delay  # Delay between API calls in seconds
        self.session = requests.Session()
        self.session.headers.update(self.headers)
        
    def _make_request(self, url: str, params: dict = None, max_retries: int = 3) -> Optional[dict]:
        """
        Make HTTP request with retry logic and rate limiting.
        """
        for attempt in range(max_retries):
            try:
                time.sleep(self.request_delay)  # Rate limiting
                response = self.session.get(url, params=params, timeout=30)
                response.raise_for_status()
                return response.json()
            except requests.exceptions.HTTPError as e:
                if response.status_code == 503:
                    logger.warning(f"Service unavailable, retrying in {2 ** attempt}s...")
                    time.sleep(2 ** attempt)  # Exponential backoff
                    continue
                logger.error(f"HTTP error on attempt {attempt + 1}: {e}")
            except requests.exceptions.RequestException as e:
                logger.error(f"Request error on attempt {attempt + 1}: {e}")
                if attempt < max_retries - 1:
                    time.sleep(2 ** attempt)
                    continue
            except Exception as e:
                logger.error(f"Unexpected error: {e}")
                break
        
        return None
        
    def get_weather_stations(self, state: str, limit: int = 5) -> pd.DataFrame:
        """
        Get weather observation stations for a given state.
        """
        try:
            url = f"{self.base_url}/stations"
            params = {'state': state, 'limit': limit}
            
            logger.info(f"Fetching stations for state: {state}")
            data = self._make_request(url, params)
            
            if not data:
                logger.warning(f"No data returned for state: {state}")
                return pd.DataFrame()
            
            stations = data.get('features', [])
            
            if not stations:
                logger.warning(f"No stations found for state: {state}")
                return pd.DataFrame()
            
            stations_list = []
            for station in stations:
                properties = station.get('properties', {})
                geometry = station.get('geometry', {})
                coords = geometry.get('coordinates', [None, None])
                
                stations_list.append({
                    'station_id': properties.get('stationIdentifier'),
                    'station_name': properties.get('name'),
                    'state': state,
                    'longitude': coords[0],
                    'latitude': coords[1],
                    'elevation': properties.get('elevation', {}).get('value'),
                    'timezone': properties.get('timeZone')
                })
            
            df = pd.DataFrame(stations_list)
            logger.info(f"Retrieved {len(df)} stations for {state}")
            return df
            
        except Exception as e:
            logger.error(f"Error fetching stations for {state}: {str(e)}")
            return pd.DataFrame()
    
    def get_latest_observations(self, station_id: str, state: str) -> pd.DataFrame:
        """
        Get latest weather observations for a specific station.
        """
        try:
            url = f"{self.base_url}/stations/{station_id}/observations/latest"
            
            data = self._make_request(url)
            
            if not data:
                logger.warning(f"No data returned for station: {station_id}")
                return pd.DataFrame()
            
            properties = data.get('properties', {})
            
            # Skip if no timestamp (indicates no recent data)
            if not properties.get('timestamp'):
                logger.warning(f"No recent observations for station: {station_id}")
                return pd.DataFrame()
            
            observation = {
                'station_id': station_id,
                'state': state,
                'timestamp': properties.get('timestamp'),
                'text_description': properties.get('textDescription'),
                'temperature_c': properties.get('temperature', {}).get('value'),
                'dewpoint_c': properties.get('dewpoint', {}).get('value'),
                'wind_direction': properties.get('windDirection', {}).get('value'),
                'wind_speed_kmh': properties.get('windSpeed', {}).get('value'),
                'wind_gust_kmh': properties.get('windGust', {}).get('value'),
                'barometric_pressure_pa': properties.get('barometricPressure', {}).get('value'),
                'visibility_m': properties.get('visibility', {}).get('value'),
                'humidity_percent': properties.get('relativeHumidity', {}).get('value'),
                'precipitation_last_hour_mm': properties.get('precipitationLastHour', {}).get('value'),
                'heat_index_c': properties.get('heatIndex', {}).get('value'),
                'wind_chill_c': properties.get('windChill', {}).get('value'),
                'extracted_at': datetime.utcnow().isoformat()
            }
            
            df = pd.DataFrame([observation])
            logger.info(f"✓ Got observation for {station_id} in {state}")
            return df
            
        except Exception as e:
            logger.error(f"Error fetching observations for {station_id}: {str(e)}")
            return pd.DataFrame()
    
    def extract_weather_data_multi_state(
        self, 
        states: List[str] = None,
        stations_per_state: int = 3,
        parallel: bool = True,
        max_workers: int = 5
    ) -> str:
        """
        Extract weather data for multiple states.
        Returns the path to the saved parquet file.
        
        Args:
            states: List of state codes. If None, uses all 50 US states + DC
            stations_per_state: Number of stations to query per state
            parallel: If True, process multiple states concurrently
            max_workers: Number of parallel workers (states processed simultaneously)
        """
        if states is None:
            states = self.ALL_US_STATES
            
        try:
            start_time = time.time()
            
            if parallel:
                logger.info(f"Starting PARALLEL extraction for {len(states)} states with {max_workers} workers")
                all_observations = self._extract_parallel(states, stations_per_state, max_workers)
            else:
                logger.info(f"Starting SEQUENTIAL extraction for {len(states)} states")
                all_observations = self._extract_sequential(states, stations_per_state)
            
            if not all_observations:
                logger.error("No observations collected from any state")
                return None
            
            # Combine all observations
            observations_df = pd.concat(all_observations, ignore_index=True)
            
            # Create filename with timestamp
            timestamp = datetime.utcnow().strftime('%Y%m%d_%H%M%S')
            filename = f"weather_observations_all_states_{timestamp}.parquet"
            filepath = os.path.join(self.output_path, filename)
            
            # Ensure directory exists
            os.makedirs(self.output_path, exist_ok=True)
            
            # Save to parquet
            table = pa.Table.from_pandas(observations_df)
            pq.write_table(table, filepath)
            
            elapsed_time = time.time() - start_time
            
            # Summary logging
            logger.info("=" * 60)
            logger.info("EXTRACTION SUMMARY")
            logger.info("=" * 60)
            logger.info(f"Execution mode: {'PARALLEL' if parallel else 'SEQUENTIAL'}")
            logger.info(f"Total time: {elapsed_time:.2f} seconds ({elapsed_time / 60:.2f} minutes)")
            logger.info(f"States processed: {len(states)}")
            logger.info(f"Total observations: {len(observations_df)}")
            logger.info(f"Unique states with data: {observations_df['state'].nunique()}")
            logger.info(f"Average per state: {len(observations_df) / observations_df['state'].nunique():.1f} observations")
            logger.info(f"Observations per second: {len(observations_df) / elapsed_time:.1f}")
            logger.info(f"Output file: {filepath}")
            logger.info(f"File size: {os.path.getsize(filepath) / 1024:.2f} KB")
            logger.info("=" * 60)
            
            return filepath
            
        except Exception as e:
            logger.error(f"Error in extract_weather_data_multi_state: {str(e)}")
            raise
    
    def _extract_parallel(self, states: List[str], stations_per_state: int, max_workers: int) -> List[pd.DataFrame]:
        """
        Extract data from multiple states in parallel using ThreadPoolExecutor.
        """
        all_observations = []
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            # Submit all state extraction tasks
            future_to_state = {
                executor.submit(self._process_state, state, stations_per_state): state 
                for state in states
            }
            
            # Process completed tasks
            for future in as_completed(future_to_state):
                state = future_to_state[future]
                try:
                    state_observations = future.result()
                    if state_observations:
                        all_observations.extend(state_observations)
                        logger.info(f"✓ {state}: {len(state_observations)} observations")
                except Exception as e:
                    logger.error(f"✗ {state}: {str(e)}")
        
        return all_observations
    
    def _extract_sequential(self, states: List[str], stations_per_state: int) -> List[pd.DataFrame]:
        """
        Extract data from states sequentially (original method).
        """
        all_observations = []
        
        for idx, state in enumerate(states, 1):
            logger.info(f"[{idx}/{len(states)}] Processing state: {state}")
            state_observations = self._process_state(state, stations_per_state)
            if state_observations:
                all_observations.extend(state_observations)
                logger.info(f"✓ {state}: {len(state_observations)} observations")
            else:
                logger.warning(f"✗ {state}: No observations")
        
        return all_observations
    
    def _process_state(self, state: str, stations_per_state: int) -> List[pd.DataFrame]:
        """
        Process a single state: get stations and their observations.
        Returns list of observation DataFrames.
        """
        try:
            observations = []
            
            # Get stations for this state
            stations_df = self.get_weather_stations(state=state, limit=stations_per_state)
            
            if stations_df.empty:
                return observations
            
            # Get observations for each station
            for station_id in stations_df['station_id']:
                if pd.notna(station_id):
                    obs_df = self.get_latest_observations(station_id, state)
                    if not obs_df.empty:
                        observations.append(obs_df)
            
            return observations
            
        except Exception as e:
            logger.error(f"Error processing state {state}: {str(e)}")
            return []


def main():
    """
    Main function for testing the extractor standalone.
    """
    output_path = os.getenv('DATA_BRONZE_PATH', '/opt/airflow/data/bronze')
    
    extractor = NOAAWeatherExtractor(
        output_path=output_path,
        request_delay=0.1  # Fast extraction
    )
    
    # Extract all 50 states + DC with parallel processing
    filepath = extractor.extract_weather_data_multi_state(
        states=None,  # None = all states
        stations_per_state=8,
        parallel=True,
        max_workers=5
    )
    
    if filepath:
        print(f"\n✓ Data extracted successfully: {filepath}")
    else:
        print("\n✗ Data extraction failed")


if __name__ == "__main__":
    main()