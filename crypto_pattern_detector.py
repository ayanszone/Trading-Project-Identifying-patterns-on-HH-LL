import requests
import pandas as pd
import numpy as np
import time
from datetime import datetime, timedelta
import json
from typing import Dict, List, Tuple, Optional
import threading
import queue

class CandlestickPatternDetector:
    def __init__(self):
        self.base_url = "https://api.coinbase.com/v2"
        self.pro_url = "https://api.exchange.coinbase.com"
        self.signal_queue = queue.Queue()
        self.monitored_coins = []
        self.last_signals = {}
        self.active_signals = {}  # Track active signals with metadata
        self.signal_confirmations = {}  # Track timeframe confirmations
        self.timeframes = {
            '1h': 3600,    # 1 hour
            '2h': 7200,    # 2 hours
            '3h': 10800,   # 3 hours
            '4h': 14400,   # 4 hours  
            '12h': 43200,  # 12 hours
            '1D': 86400    # 1 day
        }
        
    def get_top_coins(self, limit: int = 500) -> List[str]:
        """Get top coins from CoinGecko"""
        try:
            # Use a set to avoid duplicates
            coin_set = set()
            
            # First try to get all coins in one request (CoinGecko might limit to 250)
            url = f"https://api.coingecko.com/api/v3/coins/markets"
            params = {
                'vs_currency': 'usd',
                'order': 'market_cap_desc',
                'per_page': limit,
                'page': 1,
                'sparkline': 'false'
            }
            
            response = requests.get(url, params=params)
            
            if response.status_code == 200:
                data = response.json()
                
                for coin in data:
                    symbol = coin['symbol'].upper()
                    coin_set.add(f"{symbol}-USDT")
                
                # If we didn't get enough coins, try pagination
                if len(coin_set) < limit:
                    # Try page 2
                    params['page'] = 2
                    response = requests.get(url, params=params)
                    
                    if response.status_code == 200:
                        data = response.json()
                        
                        for coin in data:
                            if len(coin_set) >= limit:
                                break
                            symbol = coin['symbol'].upper()
                            coin_set.add(f"{symbol}-USDT")
                
                # Convert set to list
                coins = list(coin_set)
                
                # If we still don't have enough coins, add some popular ones
                if len(coins) < limit:
                    popular_coins = [
                        'BTC-USDT', 'ETH-USDT', 'ADA-USDT', 'DOT-USDT', 'XRP-USDT',
                        'LTC-USDT', 'BCH-USDT', 'LINK-USDT', 'XLM-USDT', 'ETC-USDT',
                        'ALGO-USDT', 'ATOM-USDT', 'BAT-USDT', 'COMP-USDT', 'CRV-USDT',
                        'DOGE-USDT', 'SOL-USDT', 'AVAX-USDT', 'MATIC-USDT', 'UNI-USDT'
                    ]
                    
                    for coin in popular_coins:
                        if coin not in coin_set and len(coins) < limit:
                            coins.append(coin)
                
                print(f"Found {len(coins)} USDT trading pairs")
                return coins[:limit]  # Ensure we don't exceed the limit
            else:
                print(f"Error fetching from CoinGecko: {response.status_code}")
                return []
        except Exception as e:
            print(f"Error getting top coins from CoinGecko: {e}")
            return []

    def get_ohlcv_data(self, symbol: str, timeframe: str = '1h', hours: int = 100) -> Optional[pd.DataFrame]:
        """Get OHLCV data for specified timeframe"""
        try:
            granularity = self.timeframes.get(timeframe, 3600)
            
            # Calculate start time based on timeframe
            end_time = datetime.utcnow()
            if timeframe == '1h':
                start_time = end_time - timedelta(hours=hours)
            elif timeframe == '2h':
                start_time = end_time - timedelta(hours=hours*2)
            elif timeframe == '3h':
                start_time = end_time - timedelta(hours=hours*3)
            elif timeframe == '4h':
                start_time = end_time - timedelta(hours=hours*4)
            elif timeframe == '12h':
                start_time = end_time - timedelta(hours=hours*12)
            elif timeframe == '1D':
                start_time = end_time - timedelta(days=hours)
            else:
                start_time = end_time - timedelta(hours=hours)
            
            # Format times for API
            start_iso = start_time.isoformat()
            end_iso = end_time.isoformat()
            
            url = f"{self.pro_url}/products/{symbol}/candles"
            params = {
                'start': start_iso,
                'end': end_iso,
                'granularity': granularity
            }
            
            response = requests.get(url, params=params)
            if response.status_code == 200:
                data = response.json()
                if not data:
                    return None
                    
                # Convert to DataFrame
                df = pd.DataFrame(data, columns=['timestamp', 'low', 'high', 'open', 'close', 'volume'])
                df['timestamp'] = pd.to_datetime(df['timestamp'], unit='s')
                df = df.sort_values('timestamp').reset_index(drop=True)
                
                # Convert to float
                for col in ['low', 'high', 'open', 'close', 'volume']:
                    df[col] = df[col].astype(float)
                    
                return df
            else:
                return None
        except Exception as e:
            print(f"Error getting data for {symbol} ({timeframe}): {e}")
            return None

    def calculate_signal_age(self, signal_time: datetime) -> str:
        """Calculate how long ago the signal was formed"""
        now = datetime.utcnow()
        age = now - signal_time.replace(tzinfo=None)
        
        if age.days > 0:
            return f"{age.days}d {age.seconds//3600}h"
        elif age.seconds >= 3600:
            return f"{age.seconds//3600}h {(age.seconds%3600)//60}m"
        else:
            return f"{age.seconds//60}m"

    def get_signal_strength(self, symbol: str, pattern: str, signal_type: str) -> int:
        """Calculate signal strength based on timeframe confirmations"""
        key = f"{symbol}_{pattern}_{signal_type}"
        if key in self.signal_confirmations:
            return len(self.signal_confirmations[key])
        return 1

    def update_signal_status(self, symbol: str, current_data: Dict) -> None:
        """Update status of active signals"""
        current_time = datetime.utcnow()
        signals_to_remove = []
        
        for signal_key, signal_info in self.active_signals.items():
            signal_age_hours = (current_time - signal_info['first_seen']).total_seconds() / 3600
            
            # Determine expiry based on timeframe
            timeframe = signal_info['timeframe']
            if timeframe == '1h':
                expiry_hours = 5
            elif timeframe == '2h':
                expiry_hours = 10
            elif timeframe == '3h':
                expiry_hours = 15
            elif timeframe == '4h':
                expiry_hours = 20
            elif timeframe == '12h':
                expiry_hours = 60
            elif timeframe == '1D':
                expiry_hours = 120
            else:
                expiry_hours = 24
            
            # Check if signal expired
            if signal_age_hours > expiry_hours:
                signal_info['status'] = 'EXPIRED'
                signals_to_remove.append(signal_key)
            
            # Check if signal invalidated (price moved significantly against signal)
            elif symbol in current_data:
                current_price = current_data[symbol]
                signal_price = signal_info['price']
                price_change = (current_price - signal_price) / signal_price * 100
                
                # Invalidate if price moved 5% against the signal
                if ((signal_info['type'] == 'BULLISH' and price_change < -5) or 
                    (signal_info['type'] == 'BEARISH' and price_change > 5)):
                    signal_info['status'] = 'INVALIDATED'
                    signals_to_remove.append(signal_key)
        
        # Remove expired/invalidated signals
        for key in signals_to_remove:
            if key in self.active_signals:
                del self.active_signals[key]

    # BULLISH PATTERNS
    def is_hammer(self, row: pd.Series) -> bool:
        """Detect Hammer pattern"""
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - max(row['open'], row['close'])
        lower_shadow = min(row['open'], row['close']) - row['low']
        
        return (lower_shadow >= 2 * body and 
                upper_shadow <= 0.1 * body and 
                body > 0)

    def is_inverted_hammer(self, row: pd.Series) -> bool:
        """Detect Inverted Hammer pattern"""
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - max(row['open'], row['close'])
        lower_shadow = min(row['open'], row['close']) - row['low']
        
        return (upper_shadow >= 2 * body and 
                lower_shadow <= 0.1 * body and 
                body > 0)

    def is_bullish_engulfing(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bullish Engulfing pattern"""
        if idx < 1:
            return False
        
        prev = df.iloc[idx - 1]
        curr = df.iloc[idx]
        
        return (prev['close'] < prev['open'] and  # Previous red
                curr['close'] > curr['open'] and  # Current green
                curr['open'] < prev['close'] and  # Current opens below prev close
                curr['close'] > prev['open'])     # Current closes above prev open

    def is_piercing_line(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Piercing Line pattern"""
        if idx < 1:
            return False
        
        prev = df.iloc[idx - 1]
        curr = df.iloc[idx]
        
        prev_body = abs(prev['close'] - prev['open'])
        
        return (prev['close'] < prev['open'] and  # Previous red
                curr['close'] > curr['open'] and  # Current green
                curr['open'] < prev['low'] and    # Gap down
                curr['close'] > prev['close'] + prev_body * 0.5)  # Closes above midpoint

    def is_morning_star(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Morning Star pattern"""
        if idx < 2:
            return False
        
        first = df.iloc[idx - 2]
        second = df.iloc[idx - 1]
        third = df.iloc[idx]
        
        first_body = abs(first['close'] - first['open'])
        second_body = abs(second['close'] - second['open'])
        
        return (first['close'] < first['open'] and  # First red
                second_body < first_body * 0.3 and  # Second small body
                third['close'] > third['open'] and  # Third green
                third['close'] > (first['open'] + first['close']) / 2)  # Third closes above first midpoint

    def is_three_white_soldiers(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Three White Soldiers pattern"""
        if idx < 2:
            return False
        
        candles = [df.iloc[idx - 2], df.iloc[idx - 1], df.iloc[idx]]
        
        for candle in candles:
            if candle['close'] <= candle['open']:  # All must be green
                return False
        
        # Each candle should close higher than previous
        return (candles[1]['close'] > candles[0]['close'] and
                candles[2]['close'] > candles[1]['close'])

    def is_bullish_harami(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bullish Harami pattern"""
        if idx < 1:
            return False
        
        prev = df.iloc[idx - 1]
        curr = df.iloc[idx]
        
        prev_body = abs(prev['close'] - prev['open'])
        curr_body = abs(curr['close'] - curr['open'])
        
        return (prev['close'] < prev['open'] and  # Previous red
                curr['close'] > curr['open'] and  # Current green
                curr_body < prev_body and  # Current body smaller
                curr['open'] > prev['close'] and  # Current opens above prev close
                curr['close'] < prev['open'])  # Current closes below prev open

    def is_three_inside_up(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Three Inside Up pattern"""
        if idx < 2:
            return False
        
        first = df.iloc[idx - 2]
        second = df.iloc[idx - 1]
        third = df.iloc[idx]
        
        # First: bearish harami
        if not (first['close'] < first['open'] and second['close'] > second['open']):
            return False
        
        # Third: green candle closing above first high
        return (third['close'] > third['open'] and third['close'] > first['high'])

    def is_three_outside_up(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Three Outside Up pattern"""
        if idx < 2:
            return False
        
        # First two candles form bullish engulfing
        if not self.is_bullish_engulfing(df, idx - 1):
            return False
        
        third = df.iloc[idx]
        second = df.iloc[idx - 1]
        
        # Third candle closes higher than second
        return (third['close'] > third['open'] and third['close'] > second['close'])

    def is_tweezer_bottom(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Tweezer Bottom pattern"""
        if idx < 1:
            return False
        
        prev = df.iloc[idx - 1]
        curr = df.iloc[idx]
        
        # Both candles have similar lows
        low_diff = abs(prev['low'] - curr['low']) / prev['low']
        
        return (prev['close'] < prev['open'] and  # First red
                curr['close'] > curr['open'] and  # Second green
                low_diff < 0.01)  # Similar lows (within 1%)

    def is_bullish_abandoned_baby(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bullish Abandoned Baby pattern"""
        if idx < 2:
            return False
        
        first = df.iloc[idx - 2]
        second = df.iloc[idx - 1]
        third = df.iloc[idx]
        
        second_body = abs(second['close'] - second['open'])
        
        return (first['close'] < first['open'] and  # First red
                second_body < 0.1 * abs(first['close'] - first['open']) and  # Second doji
                third['close'] > third['open'] and  # Third green
                second['high'] < first['low'] and  # Gap down
                second['high'] < third['low'])  # Gap up

    def is_bullish_meeting_lines(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bullish Meeting Lines pattern"""
        if idx < 1:
            return False
        
        prev = df.iloc[idx - 1]
        curr = df.iloc[idx]
        
        close_diff = abs(prev['close'] - curr['close']) / prev['close']
        
        return (prev['close'] < prev['open'] and  # Previous red
                curr['close'] > curr['open'] and  # Current green
                close_diff < 0.01)  # Similar closes

    def is_bullish_tasuki_gap(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bullish Tasuki Gap pattern"""
        if idx < 2:
            return False
        
        first = df.iloc[idx - 2]
        second = df.iloc[idx - 1]
        third = df.iloc[idx]
        
        return (first['close'] > first['open'] and  # First green
                second['close'] > second['open'] and  # Second green
                second['open'] > first['close'] and  # Gap up
                third['close'] < third['open'] and  # Third red
                third['close'] > first['close'])  # Closes in gap

    def is_bullish_three_line_strike(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bullish Three Line Strike pattern"""
        if idx < 3:
            return False
        
        candles = [df.iloc[idx - 3], df.iloc[idx - 2], df.iloc[idx - 1], df.iloc[idx]]
        
        # First three red candles
        for i in range(3):
            if candles[i]['close'] >= candles[i]['open']:
                return False
        
        # Fourth green candle engulfs all three
        fourth = candles[3]
        return (fourth['close'] > fourth['open'] and
                fourth['open'] < candles[2]['close'] and
                fourth['close'] > candles[0]['open'])

    def is_bullish_stick_sandwich(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bullish Stick Sandwich pattern"""
        if idx < 2:
            return False
        
        first = df.iloc[idx - 2]
        second = df.iloc[idx - 1]
        third = df.iloc[idx]
        
        close_diff = abs(first['close'] - third['close']) / first['close']
        
        return (first['close'] < first['open'] and  # First red
                second['close'] > second['open'] and  # Second green
                third['close'] < third['open'] and  # Third red
                close_diff < 0.01)  # First and third have similar closes

    def is_bullish_breakaway(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bullish Breakaway pattern"""
        if idx < 4:
            return False
        
        candles = [df.iloc[idx - 4], df.iloc[idx - 3], df.iloc[idx - 2], df.iloc[idx - 1], df.iloc[idx]]
        
        # First red, gap down, three small candles, then green
        return (candles[0]['close'] < candles[0]['open'] and  # First red
                candles[1]['high'] < candles[0]['low'] and  # Gap down
                candles[4]['close'] > candles[4]['open'] and  # Last green
                candles[4]['close'] > candles[0]['close'])  # Closes above first

    def is_bullish_kicker(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bullish Kicker pattern"""
        if idx < 1:
            return False
        
        prev = df.iloc[idx - 1]
        curr = df.iloc[idx]
        
        return (prev['close'] < prev['open'] and  # Previous red
                curr['close'] > curr['open'] and  # Current green
                curr['open'] > prev['high'])  # Gap up

    def is_bullish_tri_star_doji(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bullish Tri-Star Doji pattern"""
        if idx < 2:
            return False
        
        candles = [df.iloc[idx - 2], df.iloc[idx - 1], df.iloc[idx]]
        
        # All three are dojis
        for candle in candles:
            body = abs(candle['close'] - candle['open'])
            if body > 0.1 * (candle['high'] - candle['low']):
                return False
        
        # Middle doji gaps below others
        return (candles[1]['high'] < candles[0]['low'] and
                candles[1]['high'] < candles[2]['low'])

    def is_bullish_belt_hold(self, row: pd.Series) -> bool:
        """Detect Bullish Belt Hold pattern"""
        body = abs(row['close'] - row['open'])
        lower_shadow = row['open'] - row['low']
        
        return (row['close'] > row['open'] and  # Green candle
                lower_shadow < 0.1 * body and  # No lower shadow
                row['open'] == row['low'])  # Opens at low

    def is_bullish_hikkake(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bullish Hikkake pattern"""
        if idx < 3:
            return False
        
        # Inside day followed by breakout
        second = df.iloc[idx - 2]
        third = df.iloc[idx - 1]
        fourth = df.iloc[idx]
        
        return (third['high'] < second['high'] and  # Inside day
                third['low'] > second['low'] and
                fourth['close'] > second['high'])  # Breakout

    def is_bullish_homing_pigeon(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bullish Homing Pigeon pattern"""
        if idx < 1:
            return False
        
        prev = df.iloc[idx - 1]
        curr = df.iloc[idx]
        
        prev_body = abs(prev['close'] - prev['open'])
        curr_body = abs(curr['close'] - curr['open'])
        
        return (prev['close'] < prev['open'] and  # Previous red
                curr['close'] < curr['open'] and  # Current red
                curr_body < prev_body and  # Current smaller
                curr['open'] < prev['open'] and  # Current opens lower
                curr['close'] > prev['close'])  # Current closes higher

    def is_bullish_on_neck_line(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bullish On-Neck Line pattern"""
        if idx < 1:
            return False
        
        prev = df.iloc[idx - 1]
        curr = df.iloc[idx]
        
        close_diff = abs(prev['close'] - curr['close']) / prev['close']
        
        return (prev['close'] < prev['open'] and  # Previous red
                curr['close'] > curr['open'] and  # Current green
                curr['open'] < prev['low'] and  # Opens below prev low
                close_diff < 0.01)  # Closes near prev close

    def is_bullish_separating_lines(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bullish Separating Lines pattern"""
        if idx < 1:
            return False
        
        prev = df.iloc[idx - 1]
        curr = df.iloc[idx]
        
        open_diff = abs(prev['open'] - curr['open']) / prev['open']
        
        return (prev['close'] < prev['open'] and  # Previous red
                curr['close'] > curr['open'] and  # Current green
                open_diff < 0.01)  # Similar opens

    # BEARISH PATTERNS
    def is_shooting_star(self, row: pd.Series) -> bool:
        """Detect Shooting Star pattern"""
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - max(row['open'], row['close'])
        lower_shadow = min(row['open'], row['close']) - row['low']
        
        return (upper_shadow >= 2 * body and 
                lower_shadow <= 0.1 * body and 
                row['close'] < row['open'])

    def is_hanging_man(self, row: pd.Series) -> bool:
        """Detect Hanging Man pattern"""
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - max(row['open'], row['close'])
        lower_shadow = min(row['open'], row['close']) - row['low']
        
        return (lower_shadow >= 2 * body and 
                upper_shadow <= 0.1 * body and 
                row['close'] < row['open'])

    def is_bearish_engulfing(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bearish Engulfing pattern"""
        if idx < 1:
            return False
        
        prev = df.iloc[idx - 1]
        curr = df.iloc[idx]
        
        return (prev['close'] > prev['open'] and  # Previous green
                curr['close'] < curr['open'] and  # Current red
                curr['open'] > prev['close'] and  # Current opens above prev close
                curr['close'] < prev['open'])     # Current closes below prev open

    def is_dark_cloud_cover(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Dark Cloud Cover pattern"""
        if idx < 1:
            return False
        
        prev = df.iloc[idx - 1]
        curr = df.iloc[idx]
        
        prev_body = abs(prev['close'] - prev['open'])
        
        return (prev['close'] > prev['open'] and  # Previous green
                curr['close'] < curr['open'] and  # Current red
                curr['open'] > prev['high'] and   # Gap up
                curr['close'] < prev['close'] - prev_body * 0.5)  # Closes below midpoint

    def is_evening_star(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Evening Star pattern"""
        if idx < 2:
            return False
        
        first = df.iloc[idx - 2]
        second = df.iloc[idx - 1]
        third = df.iloc[idx]
        
        first_body = abs(first['close'] - first['open'])
        second_body = abs(second['close'] - second['open'])
        
        return (first['close'] > first['open'] and  # First green
                second_body < first_body * 0.3 and  # Second small body
                third['close'] < third['open'] and  # Third red
                third['close'] < (first['open'] + first['close']) / 2)  # Third closes below first midpoint

    def is_three_black_crows(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Three Black Crows pattern"""
        if idx < 2:
            return False
        
        candles = [df.iloc[idx - 2], df.iloc[idx - 1], df.iloc[idx]]
        
        for candle in candles:
            if candle['close'] >= candle['open']:  # All must be red
                return False
        
        # Each candle should close lower than previous
        return (candles[1]['close'] < candles[0]['close'] and
                candles[2]['close'] < candles[1]['close'])

    def is_bearish_harami(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bearish Harami pattern"""
        if idx < 1:
            return False
        
        prev = df.iloc[idx - 1]
        curr = df.iloc[idx]
        
        prev_body = abs(prev['close'] - prev['open'])
        curr_body = abs(curr['close'] - curr['open'])
        
        return (prev['close'] > prev['open'] and  # Previous green
                curr['close'] < curr['open'] and  # Current red
                curr_body < prev_body and  # Current body smaller
                curr['open'] < prev['close'] and  # Current opens below prev close
                curr['close'] > prev['open'])  # Current closes above prev open

    def is_three_inside_down(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Three Inside Down pattern"""
        if idx < 2:
            return False
        
        first = df.iloc[idx - 2]
        second = df.iloc[idx - 1]
        third = df.iloc[idx]
        
        # First: bearish harami
        if not (first['close'] > first['open'] and second['close'] < second['open']):
            return False
        
        # Third: red candle closing below first low
        return (third['close'] < third['open'] and third['close'] < first['low'])

    def is_three_outside_down(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Three Outside Down pattern"""
        if idx < 2:
            return False
        
        # First two candles form bearish engulfing
        if not self.is_bearish_engulfing(df, idx - 1):
            return False
        
        third = df.iloc[idx]
        second = df.iloc[idx - 1]
        
        # Third candle closes lower than second
        return (third['close'] < third['open'] and third['close'] < second['close'])

    def is_tweezer_top(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Tweezer Top pattern"""
        if idx < 1:
            return False
        
        prev = df.iloc[idx - 1]
        curr = df.iloc[idx]
        
        # Both candles have similar highs
        high_diff = abs(prev['high'] - curr['high']) / prev['high']
        
        return (prev['close'] > prev['open'] and  # First green
                curr['close'] < curr['open'] and  # Second red
                high_diff < 0.01)  # Similar highs (within 1%)

    def is_bearish_abandoned_baby(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bearish Abandoned Baby pattern"""
        if idx < 2:
            return False
        
        first = df.iloc[idx - 2]
        second = df.iloc[idx - 1]
        third = df.iloc[idx]
        
        second_body = abs(second['close'] - second['open'])
        
        return (first['close'] > first['open'] and  # First green
                second_body < 0.1 * abs(first['close'] - first['open']) and  # Second doji
                third['close'] < third['open'] and  # Third red
                second['low'] > first['high'] and  # Gap up
                second['low'] > third['high'])  # Gap down

    def is_bearish_meeting_lines(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bearish Meeting Lines pattern"""
        if idx < 1:
            return False
        
        prev = df.iloc[idx - 1]
        curr = df.iloc[idx]
        
        close_diff = abs(prev['close'] - curr['close']) / prev['close']
        
        return (prev['close'] > prev['open'] and  # Previous green
                curr['close'] < curr['open'] and  # Current red
                close_diff < 0.01)  # Similar closes

    def is_bearish_tasuki_gap(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bearish Tasuki Gap pattern"""
        if idx < 2:
            return False
        
        first = df.iloc[idx - 2]
        second = df.iloc[idx - 1]
        third = df.iloc[idx]
        
        return (first['close'] < first['open'] and  # First red
                second['close'] < second['open'] and  # Second red
                second['open'] < first['close'] and  # Gap down
                third['close'] > third['open'] and  # Third green
                third['close'] < first['close'])  # Closes in gap

    def is_bearish_three_line_strike(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bearish Three Line Strike pattern"""
        if idx < 3:
            return False
        
        candles = [df.iloc[idx - 3], df.iloc[idx - 2], df.iloc[idx - 1], df.iloc[idx]]
        
        # First three green candles
        for i in range(3):
            if candles[i]['close'] <= candles[i]['open']:
                return False
        
        # Fourth red candle engulfs all three
        fourth = candles[3]
        return (fourth['close'] < fourth['open'] and
                fourth['open'] > candles[2]['close'] and
                fourth['close'] < candles[0]['open'])

    def is_bearish_stick_sandwich(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bearish Stick Sandwich pattern"""
        if idx < 2:
            return False
        
        first = df.iloc[idx - 2]
        second = df.iloc[idx - 1]
        third = df.iloc[idx]
        
        close_diff = abs(first['close'] - third['close']) / first['close']
        
        return (first['close'] > first['open'] and  # First green
                second['close'] < second['open'] and  # Second red
                third['close'] > third['open'] and  # Third green
                close_diff < 0.01)  # First and third have similar closes

    def is_bearish_breakaway(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bearish Breakaway pattern"""
        if idx < 4:
            return False
        
        candles = [df.iloc[idx - 4], df.iloc[idx - 3], df.iloc[idx - 2], df.iloc[idx - 1], df.iloc[idx]]
        
        # First green, gap up, three small candles, then red
        return (candles[0]['close'] > candles[0]['open'] and  # First green
                candles[1]['low'] > candles[0]['high'] and  # Gap up
                candles[4]['close'] < candles[4]['open'] and  # Last red
                candles[4]['close'] < candles[0]['close'])  # Closes below first

    def is_bearish_kicker(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bearish Kicker pattern"""
        if idx < 1:
            return False
        
        prev = df.iloc[idx - 1]
        curr = df.iloc[idx]
        
        return (prev['close'] > prev['open'] and  # Previous green
                curr['close'] < curr['open'] and  # Current red
                curr['open'] < prev['low'])  # Gap down

    def is_bearish_tri_star_doji(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bearish Tri-Star Doji pattern"""
        if idx < 2:
            return False
        
        candles = [df.iloc[idx - 2], df.iloc[idx - 1], df.iloc[idx]]
        
        # All three are dojis
        for candle in candles:
            body = abs(candle['close'] - candle['open'])
            if body > 0.1 * (candle['high'] - candle['low']):
                return False
        
        # Middle doji gaps above others
        return (candles[1]['low'] > candles[0]['high'] and
                candles[1]['low'] > candles[2]['high'])

    def is_bearish_belt_hold(self, row: pd.Series) -> bool:
        """Detect Bearish Belt Hold pattern"""
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - row['open']
        
        return (row['close'] < row['open'] and  # Red candle
                upper_shadow < 0.1 * body and  # No upper shadow
                row['open'] == row['high'])  # Opens at high

    def is_bearish_on_neck_line(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bearish On-Neck Line pattern"""
        if idx < 1:
            return False
        
        prev = df.iloc[idx - 1]
        curr = df.iloc[idx]
        
        close_diff = abs(prev['close'] - curr['close']) / prev['close']
        
        return (prev['close'] > prev['open'] and  # Previous green
                curr['close'] < curr['open'] and  # Current red
                curr['open'] > prev['high'] and  # Opens above prev high
                close_diff < 0.01)  # Closes near prev close

    def is_bearish_separating_lines(self, df: pd.DataFrame, idx: int) -> bool:
        """Detect Bearish Separating Lines pattern"""
        if idx < 1:
            return False
        
        prev = df.iloc[idx - 1]
        curr = df.iloc[idx]
        
        open_diff = abs(prev['open'] - curr['open']) / prev['open']
        
        return (prev['close'] > prev['open'] and  # Previous green
                curr['close'] < curr['open'] and  # Current red
                open_diff < 0.01)  # Similar opens

    def find_higher_highs_lower_lows(self, df: pd.DataFrame, lookback: int = 20) -> Tuple[List[int], List[int]]:
        """Find higher highs and lower lows"""
        higher_highs = []
        lower_lows = []
        
        for i in range(lookback, len(df) - 1):
            # Check for higher high
            current_high = df.iloc[i]['high']
            is_hh = True
            for j in range(max(0, i - lookback), i):
                if df.iloc[j]['high'] >= current_high:
                    is_hh = False
                    break
            if is_hh:
                higher_highs.append(i)
            
            # Check for lower low
            current_low = df.iloc[i]['low']
            is_ll = True
            for j in range(max(0, i - lookback), i):
                if df.iloc[j]['low'] <= current_low:
                    is_ll = False
                    break
            if is_ll:
                lower_lows.append(i)
        
        return higher_highs, lower_lows

    def detect_patterns(self, symbol: str, df: pd.DataFrame, timeframe: str) -> List[Dict]:
        """Detect all patterns and filter by higher highs/lower lows"""
        signals = []
        
        if len(df) < 21:
            return signals
        
        # Find higher highs and lower lows
        higher_highs, lower_lows = self.find_higher_highs_lower_lows(df)
        
        # Check last few candles for patterns
        for i in range(max(0, len(df) - 5), len(df)):
            current_time = df.iloc[i]['timestamp']
            
            # BULLISH PATTERNS AT LOWER LOWS ONLY
            if i in lower_lows:
                patterns_to_check = [
                    ('Hammer', lambda: self.is_hammer(df.iloc[i])),
                    ('Inverted Hammer', lambda: self.is_inverted_hammer(df.iloc[i])),
                    ('Bullish Engulfing', lambda: self.is_bullish_engulfing(df, i)),
                    ('Piercing Line', lambda: self.is_piercing_line(df, i)),
                    ('Morning Star', lambda: self.is_morning_star(df, i)),
                    ('Three White Soldiers', lambda: self.is_three_white_soldiers(df, i)),
                    ('Bullish Harami', lambda: self.is_bullish_harami(df, i)),
                    ('Three Inside Up', lambda: self.is_three_inside_up(df, i)),
                    ('Three Outside Up', lambda: self.is_three_outside_up(df, i)),
                    ('Tweezer Bottom', lambda: self.is_tweezer_bottom(df, i)),
                    ('Bullish Abandoned Baby', lambda: self.is_bullish_abandoned_baby(df, i)),
                    ('Bullish Meeting Lines', lambda: self.is_bullish_meeting_lines(df, i)),
                    ('Bullish Tasuki Gap', lambda: self.is_bullish_tasuki_gap(df, i)),
                    ('Bullish Three Line Strike', lambda: self.is_bullish_three_line_strike(df, i)),
                    ('Bullish Stick Sandwich', lambda: self.is_bullish_stick_sandwich(df, i)),
                    ('Bullish Breakaway', lambda: self.is_bullish_breakaway(df, i)),
                    ('Bullish Kicker', lambda: self.is_bullish_kicker(df, i)),
                    ('Bullish Tri-Star Doji', lambda: self.is_bullish_tri_star_doji(df, i)),
                    ('Bullish Belt Hold', lambda: self.is_bullish_belt_hold(df.iloc[i])),
                    ('Bullish Hikkake', lambda: self.is_bullish_hikkake(df, i)),
                    ('Bullish Homing Pigeon', lambda: self.is_bullish_homing_pigeon(df, i)),
                    ('Bullish On-Neck Line', lambda: self.is_bullish_on_neck_line(df, i)),
                    ('Bullish Separating Lines', lambda: self.is_bullish_separating_lines(df, i))
                ]
                
                for pattern_name, pattern_func in patterns_to_check:
                    if pattern_func():
                        signals.append({
                            'symbol': symbol,
                            'pattern': pattern_name,
                            'type': 'BULLISH',
                            'location': 'Lower Low',
                            'timeframe': timeframe,
                            'timestamp': current_time,
                            'price': df.iloc[i]['close']
                        })
            
            # BEARISH PATTERNS AT HIGHER HIGHS ONLY
            if i in higher_highs:
                patterns_to_check = [
                    ('Shooting Star', lambda: self.is_shooting_star(df.iloc[i])),
                    ('Hanging Man', lambda: self.is_hanging_man(df.iloc[i])),
                    ('Bearish Engulfing', lambda: self.is_bearish_engulfing(df, i)),
                    ('Dark Cloud Cover', lambda: self.is_dark_cloud_cover(df, i)),
                    ('Evening Star', lambda: self.is_evening_star(df, i)),
                    ('Three Black Crows', lambda: self.is_three_black_crows(df, i)),
                    ('Bearish Harami', lambda: self.is_bearish_harami(df, i)),
                    ('Three Inside Down', lambda: self.is_three_inside_down(df, i)),
                    ('Three Outside Down', lambda: self.is_three_outside_down(df, i)),
                    ('Tweezer Top', lambda: self.is_tweezer_top(df, i)),
                    ('Bearish Abandoned Baby', lambda: self.is_bearish_abandoned_baby(df, i)),
                    ('Bearish Meeting Lines', lambda: self.is_bearish_meeting_lines(df, i)),
                    ('Bearish Tasuki Gap', lambda: self.is_bearish_tasuki_gap(df, i)),
                    ('Bearish Three Line Strike', lambda: self.is_bearish_three_line_strike(df, i)),
                    ('Bearish Stick Sandwich', lambda: self.is_bearish_stick_sandwich(df, i)),
                    ('Bearish Breakaway', lambda: self.is_bearish_breakaway(df, i)),
                    ('Bearish Kicker', lambda: self.is_bearish_kicker(df, i)),
                    ('Bearish Tri-Star Doji', lambda: self.is_bearish_tri_star_doji(df, i)),
                    ('Bearish Belt Hold', lambda: self.is_bearish_belt_hold(df.iloc[i])),
                    ('Bearish On-Neck Line', lambda: self.is_bearish_on_neck_line(df, i)),
                    ('Bearish Separating Lines', lambda: self.is_bearish_separating_lines(df, i))
                ]
                
                for pattern_name, pattern_func in patterns_to_check:
                    if pattern_func():
                        signals.append({
                            'symbol': symbol,
                            'pattern': pattern_name,
                            'type': 'BEARISH',
                            'location': 'Higher High',
                            'timeframe': timeframe,
                            'timestamp': current_time,
                            'price': df.iloc[i]['close']
                        })
        
        return signals

    def process_coin(self, symbol: str) -> None:
        """Process a single coin for patterns across all timeframes"""
        try:
            current_prices = {}
            
            for timeframe in self.timeframes.keys():
                df = self.get_ohlcv_data(symbol, timeframe)
                if df is not None and len(df) > 20:
                    current_prices[symbol] = df.iloc[-1]['close']
                    signals = self.detect_patterns(symbol, df, timeframe)
                    
                    for signal in signals:
                        # Check if this is a new signal (avoid duplicates)
                        signal_key = f"{signal['symbol']}_{signal['pattern']}_{signal['timeframe']}_{signal['timestamp']}"
                        
                        if signal_key not in self.last_signals:
                            self.last_signals[signal_key] = True
                            
                            # Track signal confirmations for strength calculation
                            confirmation_key = f"{signal['symbol']}_{signal['pattern']}_{signal['type']}"
                            if confirmation_key not in self.signal_confirmations:
                                self.signal_confirmations[confirmation_key] = set()
                            self.signal_confirmations[confirmation_key].add(timeframe)
                            
                            # Add to active signals tracking
                            self.active_signals[signal_key] = {
                                'symbol': signal['symbol'],
                                'pattern': signal['pattern'],
                                'type': signal['type'],
                                'location': signal['location'],
                                'timeframe': timeframe,
                                'price': signal['price'],
                                'timestamp': signal['timestamp'],
                                'first_seen': datetime.utcnow(),
                                'status': 'ACTIVE'
                            }
                            
                            # Calculate signal strength and age
                            signal['strength'] = self.get_signal_strength(signal['symbol'], signal['pattern'], signal['type'])
                            signal['age'] = self.calculate_signal_age(signal['timestamp'])
                            signal['status'] = 'ACTIVE'
                            
                            self.signal_queue.put(signal)
            
            # Update signal statuses
            self.update_signal_status(symbol, current_prices)
            
        except Exception as e:
            print(f"Error processing {symbol}: {e}")

    def print_signal(self, signal: Dict) -> None:
        """Print enhanced signal with age, strength, and status"""
        timestamp = signal['timestamp'].strftime('%Y-%m-%d %H:%M:%S')
        
        # Signal strength indicators
        strength_indicator = "⭐" * min(signal.get('strength', 1), 6)  # Max 6 stars
        
        # Status indicator
        status_icon = {
            'ACTIVE': '🟢',
            'EXPIRED': '🟡', 
            'INVALIDATED': '🔴'
        }.get(signal.get('status', 'ACTIVE'), '🟢')
        
        print(f"{status_icon} {signal['symbol']} | {signal['pattern']} ({signal['type']}) | {signal['location']} | {signal['timeframe']} | ${signal['price']:.4f} | Age: {signal.get('age', '0m')} | Strength: {strength_indicator} ({signal.get('strength', 1)}) | {timestamp}")

    def print_active_signals_summary(self) -> None:
        """Print summary of currently active signals"""
        active_count = len([s for s in self.active_signals.values() if s['status'] == 'ACTIVE'])
        expired_count = len([s for s in self.active_signals.values() if s['status'] == 'EXPIRED'])
        invalidated_count = len([s for s in self.active_signals.values() if s['status'] == 'INVALIDATED'])
        
        print(f"\n📊 SIGNALS SUMMARY: Active: {active_count} | Expired: {expired_count} | Invalidated: {invalidated_count}")

    def monitor_coins(self, coins: List[str]) -> None:
        """Monitor coins for patterns"""
        print(f"Monitoring {len(coins)} coins on timeframes: 1h, 2h, 3h, 4h, 12h, 1D")
        print("BULLISH patterns at Lower Lows | BEARISH patterns at Higher Highs")
        print("Signal Features: Age tracking | Strength (timeframe confirmations) | Status (Active/Expired/Invalidated)")
        print("=" * 120)
        
        while True:
            try:
                # Process coins in batches
                batch_size = 3
                for i in range(0, len(coins), batch_size):
                    batch = coins[i:i + batch_size]
                    threads = []
                    
                    for coin in batch:
                        thread = threading.Thread(target=self.process_coin, args=(coin,))
                        threads.append(thread)
                        thread.start()
                    
                    for thread in threads:
                        thread.join()
                    
                    # Print signals
                    while not self.signal_queue.empty():
                        signal = self.signal_queue.get()
                        self.print_signal(signal)
                    
                    time.sleep(2)
                
                # Print summary and cleanup old confirmations
                self.print_active_signals_summary()
                
                # Clean up old signal confirmations (older than 24 hours)
                current_time = datetime.utcnow()
                keys_to_remove = []
                for key, info in self.active_signals.items():
                    if (current_time - info['first_seen']).total_seconds() > 86400:  # 24 hours
                        keys_to_remove.append(key)
                
                for key in keys_to_remove:
                    if key in self.active_signals:
                        del self.active_signals[key]
                
                print(f"Scan completed at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}. Next scan in 60 seconds...")
                time.sleep(60)
                
            except KeyboardInterrupt:
                print("\nStopped.")
                break
            except Exception as e:
                print(f"Error: {e}")
                time.sleep(30)

def main():
    detector = CandlestickPatternDetector()
    
    print("🔍 Crypto Pattern Detector Starting...")
    print("Fetching top 500 coins...")
    
    coins = detector.get_top_coins(500)
    
    if not coins:
        print("❌ Could not fetch coins. Using default list...")
        coins = [
            'BTC-USDT', 'ETH-USDT', 'ADA-USDT', 'DOT-USDT', 'XRP-USDT',
            'LTC-USDT', 'BCH-USDT', 'LINK-USDT', 'XLM-USDT', 'ETC-USDT'
        ]
    
    print(f"✅ Monitoring {len(coins)} coins")
    detector.monitor_coins(coins)

if __name__ == "__main__":
    main()
