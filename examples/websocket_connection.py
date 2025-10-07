"""
WebSocket connection example with price data subscription.
"""

import asyncio
from src.exchange.lighter import LighterExchange
from utils.logger import setup_logger

logger = setup_logger(__name__)

async def main():
    """Connect to WebSocket and subscribe to price data"""
    
    # Initialize exchange with WebSocket enabled
    exchange = LighterExchange(use_ws=True, order_book_ids=[0, 1, 2])
    
    try:
        # Initialize WebSocket connection
        await exchange.initialize_ws()
        
        if exchange.ws_client and exchange.ws_client.is_connected():
            logger.info("WebSocket connected successfully")
        else:
            logger.error("Failed to connect to WebSocket")
            return
        
        # Subscribe to symbols for price data
        symbols = ["BTC", "ETH"]
        success = await exchange.subscribe_symbols(symbols)
        
        if success:
            logger.info(f"Subscribed to symbols: {symbols}")
        else:
            logger.error("Failed to subscribe to symbols")
            return
        
        # Wait for some price data
        logger.info("Waiting for price data...")
        await asyncio.sleep(10)
        
        # Get current prices
        for symbol in symbols:
            price = await exchange.get_current_price(symbol)
            if price:
                logger.info(f"{symbol}: ${price:.2f}")
            else:
                logger.warning(f"No price data for {symbol}")
        
        # Keep connection alive for demonstration
        logger.info("WebSocket connection active. Press Ctrl+C to exit.")
        await asyncio.sleep(30)
        
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    except Exception as e:
        logger.error(f"Error: {e}")
    finally:
        await exchange.close()
        logger.info("WebSocket connection closed")

if __name__ == "__main__":
    asyncio.run(main())
