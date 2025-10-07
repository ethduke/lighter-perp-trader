#!/usr/bin/env python3
"""
Example Trading Strategy Runner
"""

import asyncio
import sys
from src.exchange.lighter import LighterExchange
from src.strategy.buyandhold import BuyAndHoldStrategy, BuyAndHoldConfig
from utils.logger import setup_logger

logger = setup_logger(__name__)


async def run_buyandhold_strategy():
    """Run Buy and Hold Strategy"""
    logger.info("BUY AND HOLD STRATEGY")
    
    exchange = LighterExchange(use_ws=True)
    
    config = BuyAndHoldConfig(
        symbol="ETH",
        position_size_usd=1500.0,   # $50 position (reasonable for $54.94 balance)
        stop_loss_pct=2.0,        # 2% stop loss
        take_profit_pct=2.0,      # 2% take profit
        max_hold_hours=24         # 24 hours max hold
    )
    
    try:
        # Create and run strategy
        strategy = BuyAndHoldStrategy(exchange, config)
        await strategy.initialize()
        await strategy.run()
    except Exception as e:
        logger.error(f"Buy and Hold strategy error: {e}")
        raise
    finally:
        await exchange.close()


async def main():
    """Main function with strategy selection"""
    
    await run_buyandhold_strategy()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Program interrupted by user")
    except Exception as e:
        logger.error(f"Program error: {e}")
        sys.exit(1)
