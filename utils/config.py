import os
import yaml
from dotenv import load_dotenv

load_dotenv()

class Config:
    """Configuration class that loads settings from config.yaml and environment variables."""
    
    def __init__(self):
        # Load config from config.yaml
        try:
            with open('config.yaml', 'r') as file:
                config = yaml.safe_load(file)
        except FileNotFoundError:
            raise FileNotFoundError("config.yaml file not found. Please create it with your configuration.")
        except yaml.YAMLError as e:
            raise yaml.YAMLError(f"Error parsing config.yaml: {e}")

        # Logging
        self.LOG_FILE_PATH = config.get("LOG_FILE_PATH")

        # Lighter Exchange Settings
        self.LIGHTER_API_URL = config.get("LIGHTER_API_URL", "https://mainnet.zklighter.elliot.ai/")
        self.LIGHTER_WS_URL = config.get("LIGHTER_WS_URL", "wss://mainnet.zklighter.elliot.ai/stream")
        self.LIGHTER_API_KEY_INDEX = int(config.get("LIGHTER_API_KEY_INDEX"))
        # Max allowed slippage for market orders (fraction, e.g. 0.01 = 1%)
        self.LIGHTER_MAX_SLIPPAGE = float(config.get("LIGHTER_MAX_SLIPPAGE", 0.01))

        # Lighter credentials
        self.LIGHTER_PRIVATE_KEY = os.environ.get("LIGHTER_PRIVATE_KEY")
        self.LIGHTER_L1_ADDRESS = os.environ.get("LIGHTER_L1_ADDRESS")
        
        # Markets file configuration
        self.LIGHTER_MARKETS_FILE = config.get("LIGHTER_MARKETS_FILE", "data/lighter_markets.json")

# Create a singleton instance
CONFIG = Config()
