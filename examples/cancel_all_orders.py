"""
Cancel All Orders
"""

import asyncio
from src.exchange.lighter import LighterExchange
from utils.logger import setup_logger

logger = setup_logger(__name__)

async def main():
    """Cancel all active orders"""
    
    # Initialize exchange
    exchange = LighterExchange(use_ws=True)
    
    try:
        # Initialize account for trading
        await exchange._initialize_account()
        
        if not exchange.signer_client:
            logger.error("SignerClient not available. Cannot cancel orders.")
            logger.error("Please configure a valid private key to enable trading.")
            return
        
        # Get current positions to see what orders might exist
        positions = await exchange.get_positions()
        logger.info(f"Current positions: {len(positions)}")
        
        # Cancel all orders
        logger.info("Cancelling all active orders...")
        
        result = await exchange.cancel_all_orders()
        
        if "error" in result:
            logger.error(f"Failed to cancel orders: {result['error']}")
        else:
            logger.info(f"Orders cancelled successfully: {result}")
        
    except Exception as e:
        logger.error(f"Error: {e}")
    finally:
        await exchange.close()

if __name__ == "__main__":
    asyncio.run(main())
