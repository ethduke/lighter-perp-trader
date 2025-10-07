"""
Simple market order placement example.
"""

import asyncio
from src.exchange.lighter import LighterExchange
from utils.logger import setup_logger

logger = setup_logger(__name__)

async def main():
    """Place a market order"""
    
    # Initialize exchange
    exchange = LighterExchange(use_ws=True)
    
    try:
        # Initialize account for trading
        await exchange._initialize_account()
        
        # Initialize WebSocket connection for price data
        if exchange.use_ws:
            try:
                ws_connected = await exchange.initialize_ws()
                if not ws_connected:
                    logger.warning("WebSocket connection failed, continuing without real-time price data")
            except Exception as ws_error:
                logger.warning(f"WebSocket initialization failed: {ws_error}")
        
        if not exchange.signer_client:
            logger.error("SignerClient not available. Cannot place orders.")
            logger.error("Please configure a valid private key to enable trading.")
            logger.error("Set LIGHTER_PRIVATE_KEY environment variable with your private key.")
            return
        
        # Get current price for reference
        symbol = "ETH"
        
        try:
            current_price = await exchange.get_current_price(symbol)
            
            if not current_price:
                logger.warning(f"Could not get current price for {symbol}")
        except Exception as price_error:
            logger.warning(f"Price retrieval failed: {price_error}")
        
        # Place market order (buy $10 worth)
        quote_quantity = 10.0  # $10 USD
        
        try:
            result = await exchange.place_market_order(
                symbol=symbol,
                side="BUY",
                quote_quantity=quote_quantity
            )
            
            if "error" in result:
                logger.error(f"Failed to place market order: {result['error']}")
            else:
                logger.info(f"Market order placed successfully!")
                logger.info(f"Order details: {result}")
        except Exception as order_error:
            logger.error(f"Order placement failed: {order_error}")
        
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
    finally:
        await exchange.close()

if __name__ == "__main__":
    asyncio.run(main())
