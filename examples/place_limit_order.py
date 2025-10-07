"""
Place Limit Order
"""

import asyncio
from src.exchange.lighter import LighterExchange
from utils.logger import setup_logger

logger = setup_logger(__name__)

async def main():
    """Place a limit order"""
    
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
            return
        
        # Get current price for reference
        symbol = "BTC"
        
        try:
            current_price = await exchange.get_current_price(symbol)
            
            if not current_price:
                logger.warning(f"Could not get current price for {symbol}")
        except Exception as price_error:
            logger.warning(f"Price retrieval failed: {price_error}")
        
        # Place limit order (buy at 5% below current price)
        if current_price:
            limit_price = current_price * 0.95
            quantity = 0.001  # 0.001 BTC
            
            logger.info(f"Placing limit buy order: {quantity} {symbol} at ${limit_price:.2f}")
            
            try:
                result = await exchange.place_limit_order(
                    symbol=symbol,
                    side="BUY",
                    quantity=quantity,
                    price=limit_price
                )
                
                if "error" in result:
                    logger.error(f"Failed to place limit order: {result['error']}")
                else:
                    logger.info(f"Limit order placed successfully: {result}")
            except Exception as order_error:
                logger.error(f"Order placement failed: {order_error}")
        else:
            logger.error("Cannot place limit order without current price")
        
    except Exception as e:
        logger.error(f"Error: {e}")
    finally:
        await exchange.close()

if __name__ == "__main__":
    asyncio.run(main())
