"""
Discover all available markets on Lighter exchange using the orderBooks API endpoint.
"""

import asyncio
import aiohttp
import json
from utils.logger import setup_logger
from utils.config import CONFIG

# Constants
ORDERBOOKS_API_URL = f"{CONFIG.LIGHTER_API_URL}api/v1/orderBooks"
API_HEADERS = {"accept": "application/json"}

logger = setup_logger(__name__)

async def discover_all_markets():
    """Discover all available markets on Lighter exchange using orderBooks API"""
    
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(ORDERBOOKS_API_URL, headers=API_HEADERS) as response:
                if response.status == 200:
                    data = await response.json()
                    
                    markets = []
                    if data.get("code") == 200 and "order_books" in data:
                        for order_book in data["order_books"]:
                            market_info = {
                                "market_id": order_book.get("market_id"),
                                "symbol": order_book.get("symbol"),
                                "status": order_book.get("status"),
                                "taker_fee": order_book.get("taker_fee"),
                                "maker_fee": order_book.get("maker_fee"),
                                "liquidation_fee": order_book.get("liquidation_fee"),
                                "min_base_amount": order_book.get("min_base_amount"),
                                "min_quote_amount": order_book.get("min_quote_amount"),
                                "supported_size_decimals": order_book.get("supported_size_decimals"),
                                "supported_price_decimals": order_book.get("supported_price_decimals"),
                                "supported_quote_decimals": order_book.get("supported_quote_decimals")
                            }
                            markets.append(market_info)
                    
                    return markets
                else:
                    logger.error(f"API request failed with status {response.status}")
                    return []
                    
    except Exception as e:
        logger.error(f"Error discovering markets: {e}")
        return []

async def main():
    """Main function to discover and display all markets"""
    
    # Discover all markets
    markets = await discover_all_markets()
    
    if markets:
        # Sort by market ID
        markets.sort(key=lambda x: x["market_id"])
        
        # Display basic market information
        print("Markets:")
        for market in markets:
            status_indicator = "✓" if market["status"] == "active" else "✗"
            print(f"{market['market_id']:3d}: {market['symbol']:15s} {status_indicator} "
                  f"(Min: {market['min_base_amount']}, Decimals: {market['supported_size_decimals']})")
        
        # Display detailed information for active markets
        active_markets = [m for m in markets if m["status"] == "active"]
        print(f"\nFound {len(active_markets)} active markets out of {len(markets)} total markets")
        
        # Show some statistics
        print(f"\nMarket Statistics:")
        print(f"Total markets: {len(markets)}")
        print(f"Active markets: {len(active_markets)}")
        print(f"Inactive markets: {len(markets) - len(active_markets)}")
        
        return markets
    else:
        print("No markets discovered")
        return []

if __name__ == "__main__":
    asyncio.run(main())
