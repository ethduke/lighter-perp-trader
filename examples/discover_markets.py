"""
Discover all available markets on Lighter exchange using built-in methods.
"""

import asyncio
from src.exchange.lighter import LighterExchange
from utils.logger import setup_logger

logger = setup_logger(__name__)

async def discover_all_markets():
    """Discover all available markets on Lighter exchange"""
    
    # Initialize exchange
    exchange = LighterExchange(use_ws=False)
    
    try:
        # Use discover_and_refresh_markets method
        discovered_markets = await exchange.discover_and_refresh_markets()
        
        markets = []
        if discovered_markets:
            for market_id, symbol in discovered_markets.items():
                market_info = {
                    "market_id": market_id,
                    "symbol": symbol
                }
                markets.append(market_info)
        
        return markets
        
    except Exception as e:
        logger.error(f"Error discovering markets: {e}")
        return []
    finally:
        await exchange.close()

async def main():
    """Main function to discover and display all markets"""
    
    # Discover all markets
    markets = await discover_all_markets()
    
    if markets:
        # Sort by market ID
        markets.sort(key=lambda x: x["market_id"])
        
        # Create a list in format "MARKET_ID: SYMBOL"
        market_list = [f"{market['market_id']}: {market['symbol']}" for market in markets]
        
        print("Markets:")
        for market in market_list:
            print(market)
        
        return market_list
    else:
        print("No markets discovered")
        return []

if __name__ == "__main__":
    asyncio.run(main())
