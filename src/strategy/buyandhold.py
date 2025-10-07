import asyncio
import time
from typing import Dict, List, Optional
from datetime import datetime, timedelta
from dataclasses import dataclass
from utils.logger import setup_logger
from src.exchange.lighter import LighterExchange

logger = setup_logger(__name__)

@dataclass
class BuyAndHoldConfig:
    """Configuration for Buy and Hold strategy"""
    symbol: str = "BTC"
    position_size_usd: float = 50.0
    stop_loss_pct: float = 2.0  # 2% stop loss
    take_profit_pct: float = 2.0  # 2% take profit
    entry_price: Optional[float] = None  # If None, will use market price
    max_hold_hours: int = 24  # Maximum hold time


class BuyAndHoldStrategy:
    """
    Buy and Hold Strategy for Lighter Exchange
    
    This strategy opens a position and places stop loss and take profit orders.
    It's a simple buy-and-hold approach with risk management.
    """
    
    def __init__(self, exchange: LighterExchange, config: BuyAndHoldConfig = None):
        self.exchange = exchange
        self.config = config or BuyAndHoldConfig()
        
        # Position tracking
        self.position_opened = False
        self.entry_price = None
        self.stop_order_placed = False
        self.take_profit_order_placed = False
        self.position_size = None
        
        # Order tracking
        self.stop_order_id = None
        self.take_profit_order_id = None
        
        # Performance tracking
        self.total_trades = 0
        self.winning_trades = 0
        self.total_pnl = 0.0
        
    async def initialize(self):
        """Initialize the strategy"""
        logger.info("Initializing Buy and Hold Strategy")
        logger.info(f"Symbol: {self.config.symbol}")
        logger.info(f"Position Size: ${self.config.position_size_usd}")
        logger.info(f"Stop Loss: {self.config.stop_loss_pct}%")
        logger.info(f"Take Profit: {self.config.take_profit_pct}%")
        
        # Get market ID for the symbol
        market_id = await self._get_market_id_for_symbol(self.config.symbol)
        if market_id is None:
            raise ValueError(f"Unknown symbol: {self.config.symbol}")
        
        logger.info(f"Market ID for {self.config.symbol}: {market_id}")
        
        # Initialize WebSocket with correct market ID
        if self.exchange.use_ws:
            # Set the correct market ID for WebSocket
            self.exchange.order_book_ids = [market_id]
            
            await self.exchange.initialize_ws()
            if self.exchange.ws_client and self.exchange.ws_client.is_connected():
                logger.info("WebSocket connected for real-time price data")
            else:
                logger.error("WebSocket failed to connect - cannot proceed without real-time data")
                raise RuntimeError("WebSocket connection failed - required for real-time trading")
        
        # Initialize account for trading (this initializes SignerClient)
        await self.exchange._initialize_account()
        if self.exchange.signer_client:
            logger.info("SignerClient initialized - ready for trading")
        else:
            logger.warning("SignerClient not available - trading will be disabled")
        
        logger.info("Buy and Hold Strategy initialized")
    
    async def _get_market_id_for_symbol(self, symbol: str) -> Optional[int]:
        """Get market ID for a symbol"""
        try:
            market_id = await self.exchange._get_market_id(symbol)
            return market_id
        except Exception as e:
            logger.error(f"Failed to get market ID for {symbol}: {e}")
            return None

    async def run(self):
        """Run the buy and hold strategy"""
        logger.info(f"Starting buy and hold for {self.config.symbol}")
        
        try:
            # Open position
            await self._open_position()
            
            if self.position_opened:
                # Place stop loss and take profit orders
                await self._place_stop_loss_order()
                await self._place_take_profit_order()
                
                # Monitor position until exit
                await self._monitor_position()
            else:
                logger.error("Failed to open position - strategy cannot continue")
                
        except Exception as e:
            logger.error(f"Strategy error: {e}")
            raise
        finally:
            # Close position if still open
            if self.position_opened:
                await self._close_position()
    
    async def _open_position(self):
        """Open the initial position"""
        try:
            logger.info(f"Opening position for {self.config.symbol}")
            
            # Get current price if not specified
            if self.config.entry_price is None:
                # Subscribe to the symbol for WebSocket data (like in test_websocket.py)
                logger.info(f"Subscribing to {self.config.symbol} for real-time price data...")
                sub_ok = await self.exchange.subscribe_symbols([self.config.symbol])
                if not sub_ok:
                    logger.error(f"Failed to subscribe to {self.config.symbol}")
                    return
                
                # Wait for WebSocket to receive first price data (based on test_websocket.py findings)
                logger.info("Waiting for WebSocket to receive first price data...")
                await asyncio.sleep(3)  # Wait for WebSocket data (test shows ~3s needed)
                
                current_price = await self.exchange.get_current_price(self.config.symbol)
                if not current_price:
                    logger.error(f"Could not get current price for {self.config.symbol}")
                    logger.error("No WebSocket price data available - cannot proceed without real price data")
                    return
                
                logger.info(f"Current {self.config.symbol} price: ${current_price:.2f}")
                
                self.entry_price = current_price
            else:
                self.entry_price = self.config.entry_price
            
            # Calculate position size
            self.position_size = self.config.position_size_usd / self.entry_price
            
            # Check if SignerClient is available
            if not self.exchange.signer_client:
                logger.error("SignerClient not available. Cannot place orders.")
                logger.error("Please configure a valid private key to enable trading.")
                return
            
            # Place market buy order
            result = await self.exchange.place_market_order(
                symbol=self.config.symbol,
                side="BUY",
                quote_quantity=self.config.position_size_usd
            )
            
            if "error" in result:
                logger.error(f"Failed to open position: {result['error']}")
                return
            
            self.position_opened = True
            self.total_trades += 1
            
            logger.info(f"Position opened at ${self.entry_price:.6f}")
            logger.info(f"Position size: {self.position_size:.6f} {self.config.symbol}")
            
        except Exception as e:
            logger.error(f"Error opening position: {e}")
    
    async def _place_stop_loss_order(self):
        """Place stop loss order"""
        try:
            if not self.position_opened or not self.entry_price:
                return
            
            stop_price = self.entry_price * (1 - self.config.stop_loss_pct / 100)
            
            logger.info(f"Placing stop loss order at ${stop_price:.6f}")
            
            result = await self.exchange.place_stop_loss_order(
                symbol=self.config.symbol,
                side="SELL",
                quantity=self.position_size,
                stop_price=stop_price
            )
            
            if "error" not in result:
                self.stop_order_placed = True
                self.stop_order_id = result.get("order_id")
                logger.info(f"Stop loss order placed at ${stop_price:.6f}")
            else:
                logger.error(f"Failed to place stop loss order: {result['error']}")
                
        except Exception as e:
            logger.error(f"Error placing stop loss order: {e}")
    
    async def _place_take_profit_order(self):
        """Place take profit order"""
        try:
            if not self.position_opened or not self.entry_price:
                return
            
            take_profit_price = self.entry_price * (1 + self.config.take_profit_pct / 100)
            
            logger.info(f"Placing take profit order at ${take_profit_price:.6f}")
            
            result = await self.exchange.place_take_profit_order(
                symbol=self.config.symbol,
                side="SELL",
                quantity=self.position_size,
                price=take_profit_price
            )
            
            if "error" not in result:
                self.take_profit_order_placed = True
                self.take_profit_order_id = result.get("order_id")
                logger.info(f"Take profit order placed at ${take_profit_price:.6f}")
            else:
                logger.error(f"Failed to place take profit order: {result['error']}")
                
        except Exception as e:
            logger.error(f"Error placing take profit order: {e}")
    
    async def _monitor_position(self):
        """Monitor position and check for exit conditions"""
        try:
            logger.info("Monitoring position...")
            
            start_time = datetime.now()
            max_exit_time = start_time + timedelta(hours=self.config.max_hold_hours)
            
            while self.position_opened and datetime.now() < max_exit_time:
                # Check current price and calculate P&L
                current_price = await self.exchange.get_current_price(self.config.symbol)
                if current_price:
                    unrealized_pnl = (current_price - self.entry_price) / self.entry_price * 100
                    
                    # Check exit conditions
                    await self._check_exit_conditions(self.entry_price, unrealized_pnl)
                
                # Wait before next check
                await asyncio.sleep(5)
            
            # If we reach max hold time, close position
            if self.position_opened:
                logger.info("Maximum hold time reached - closing position")
                await self._close_position()
                
        except Exception as e:
            logger.error(f"Error monitoring position: {e}")
    
    async def _check_exit_conditions(self, entry_price: float, unrealized_pnl: float):
        """Check if position should be closed"""
        try:
            # Check if stop loss or take profit was hit
            if unrealized_pnl <= -self.config.stop_loss_pct:
                logger.info(f"Stop loss triggered: {unrealized_pnl:.2f}%")
                await self._close_position()
            elif unrealized_pnl >= self.config.take_profit_pct:
                logger.info(f"Take profit triggered: {unrealized_pnl:.2f}%")
                await self._close_position()
                
        except Exception as e:
            logger.error(f"Error checking exit conditions: {e}")
    
    async def _calculate_pnl(self):
        """Calculate current P&L"""
        try:
            if not self.position_opened or not self.entry_price:
                return 0.0
            
            current_price = await self.exchange.get_current_price(self.config.symbol)
            if current_price:
                pnl_pct = (current_price - self.entry_price) / self.entry_price * 100
                pnl_usd = pnl_pct / 100 * self.config.position_size_usd
                return pnl_usd
            
            return 0.0
            
        except Exception as e:
            logger.error(f"Error calculating P&L: {e}")
            return 0.0
    
    async def _close_position(self):
        """Close the position"""
        try:
            if not self.position_opened:
                return
            
            logger.info(f"Closing position for {self.config.symbol}")
            
            # Calculate final P&L
            pnl_usd = await self._calculate_pnl()
            if pnl_usd > 0:
                self.winning_trades += 1
            
            self.total_pnl += pnl_usd
            
            # Close position
            result = await self.exchange.close_position(self.config.symbol)
            
            if "error" not in result:
                self.position_opened = False
                logger.info(f"Position closed for {self.config.symbol}")
                logger.info(f"Entry price: ${self.entry_price:.6f}")
                logger.info(f"Final P&L: ${pnl_usd:.2f}")
            else:
                logger.error(f"Failed to close position: {result['error']}")
                
        except Exception as e:
            logger.error(f"Error closing position: {e}")
    
    def get_status(self) -> Dict:
        """Get current strategy status"""
        return {
            "position_opened": self.position_opened,
            "entry_price": self.entry_price,
            "position_size": self.position_size,
            "total_trades": self.total_trades,
            "winning_trades": self.winning_trades,
            "total_pnl": self.total_pnl
        }
