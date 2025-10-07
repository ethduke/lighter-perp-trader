"""
Get Funding Rates
"""

import asyncio
from src.exchange.lighter import LighterExchange
from utils.logger import setup_logger

logger = setup_logger(__name__)

async def main():
    """Get funding rates for trading pairs"""
    
    # Initialize exchange
    exchange = LighterExchange(use_ws=False)  # No WebSocket needed for this
    
    try:
        # Get funding rates
        logger.info("Fetching funding rates...")
        
        funding_rates = await exchange.get_funding_rates()
        
        if "error" in funding_rates:
            logger.error(f"Failed to get funding rates: {funding_rates['error']}")
        else:
            logger.info("Funding rates retrieved successfully:")
            
            # Display funding rates
            for symbol, data in funding_rates.items():
                if isinstance(data, dict) and 'funding_rate' in data:
                    rate = data['funding_rate']
                    logger.info(f"{symbol}: {rate:.6f} ({rate*100:.4f}%)")
                else:
                    logger.info(f"{symbol}: {data}")
        
    except Exception as e:
        logger.error(f"Error: {e}")
    finally:
        await exchange.close()

if __name__ == "__main__":
    asyncio.run(main())
