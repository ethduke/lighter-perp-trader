# Lighter Perpetual Trader

A Python trading bot for automated perpetual futures trading on the Lighter exchange.
This repo is mostly example code to help you build trading strategies for the Lighter exchange.


For detailed information about the Lighter exchange API and trading features, visit the [official Lighter documentation](https://github.com/elliottech/lighter-python/tree/main/docs).

## Quick Start

1. **Install dependencies**:
   ```bash
   pip install -r requirements.txt
   ```

2. **Configure your settings** in `config.yaml`:
   ```yaml
   LIGHTER_API_URL: "https://mainnet.zklighter.elliot.ai/"
   LIGHTER_API_KEY_INDEX: 2
   LIGHTER_MAX_SLIPPAGE: 0.01
   ```

3. **Set up environment variables** in `.env` file:
   ```bash
   # Create .env file in the project root
   LIGHTER_PRIVATE_KEY=your_private_key_here
   LIGHTER_L1_ADDRESS=your_l1_address_here
   ```

4. **Run the trading bot**:
   ```bash
   python3 main.py
   ```

## Account Configuration

The bot automatically discovers your Lighter account using your unique L1 address and selects the first sub-account for trading.

### Account Discovery Process

The bot follows this process to set up your account:

1. **L1 Address Lookup**: Uses your `LIGHTER_L1_ADDRESS` to query Lighter API
2. **Sub-Account Discovery**: Finds all sub-accounts associated with your L1 address
3. **Primary Account Selection**: Automatically selects the first sub-account (index 0)
4. **Account Index Caching**: Stores the account index for all future operations

## Examples

Check the `examples/` directory for:
- `place_market_order.py` - Place market orders
- `place_limit_order.py` - Place limit orders  
- `websocket_connection.py` - Real-time price data
- `get_funding_rates.py` - Get funding rates
- `cancel_all_orders.py` - Cancel all orders
- `discover_markets.py` - Discover all markets on Lighter

## Strategy

The default strategy implements a simple buy-and-hold approach:
- Opens a position with configurable size
- Places stop loss and take profit orders
- Monitors position and exits based on conditions

## Implemented Methods

### `lighter.py`
- `get_account_balance`
- `get_open_positions`
- `place_market_order`
- `place_limit_order`
- `cancel_order`
- `cancel_all_orders`
- `get_funding_rates`
- `get_order_status`
- `get_position_info`

### `lighter_ws.py`
- `connect`
- `subscribe_ticker`
- `subscribe_orderbook`
- `subscribe_trades`
- `on_message`
- `on_error`
- `on_close`
- `disconnect`
