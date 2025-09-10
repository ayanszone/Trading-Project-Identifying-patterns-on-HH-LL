import requests
import pandas as pd
import numpy as np
import time
from datetime import datetime, timedelta, timezone
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, List, Optional, Tuple
import os

class ProperPatternDetector:
    def __init__(self):
        self.base_url = "https://api.binance.com/api/v3"
        self.timeframe = '1h'
        self.processed_candles = set()
        
    def get_utc_now(self) -> datetime:
        return datetime.now(timezone.utc)
    
    def clear_screen(self):
        """Clear screen for fresh output"""
        os.system('cls' if os.name == 'nt' else 'clear')
    
    def get_top_500_usdt_pairs(self) -> List[str]:
        """Get top 500 USDT trading pairs by volume"""
        try:
            print("🔍 Fetching top 500 USDT pairs...")
            response = requests.get(f"{self.base_url}/ticker/24hr", timeout=15)
            if response.status_code == 200:
                tickers = response.json()
                
                # Filter USDT pairs with minimum volume
                usdt_pairs = []
                for ticker in tickers:
                    if (ticker['symbol'].endswith('USDT') and 
                        float(ticker['quoteVolume']) > 100000):
                        usdt_pairs.append({
                            'symbol': ticker['symbol'],
                            'volume': float(ticker['quoteVolume'])
                        })
                
                # Sort by volume and take top 500
                usdt_pairs.sort(key=lambda x: x['volume'], reverse=True)
                top_pairs = [pair['symbol'] for pair in usdt_pairs[:500]]
                
                print(f"✅ Found {len(top_pairs)} valid USDT pairs")
                return top_pairs
            
        except Exception as e:
            print(f"❌ Error fetching pairs: {e}")
        
        # Fallback pairs
        return [
            'BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'XRPUSDT', 'ADAUSDT',
            'DOGEUSDT', 'SOLUSDT', 'TRXUSDT', 'DOTUSDT', 'MATICUSDT',
            'LTCUSDT', 'AVAXUSDT', 'LINKUSDT', 'ATOMUSDT', 'UNIUSDT'
        ]

    def get_kline_data(self, symbol: str, limit: int = 100) -> Optional[pd.DataFrame]:
        """Get 1H candlestick data for symbol"""
        try:
            response = requests.get(f"{self.base_url}/klines", params={
                'symbol': symbol,
                'interval': '1h',
                'limit': limit
            }, timeout=10)
            
            if response.status_code != 200:
                return None
            
            data = response.json()
            if not data:
                return None
            
            # Convert to DataFrame
            df = pd.DataFrame(data, columns=[
                'timestamp', 'open', 'high', 'low', 'close', 'volume',
                'close_time', 'quote_volume', 'trades', 'taker_buy_base',
                'taker_buy_quote', 'ignore'
            ])
            
            # Keep only needed columns and convert types
            df = df[['timestamp', 'open', 'high', 'low', 'close', 'volume']].copy()
            df['timestamp'] = pd.to_datetime(df['timestamp'], unit='ms', utc=True)
            
            for col in ['open', 'high', 'low', 'close', 'volume']:
                df[col] = pd.to_numeric(df[col], errors='coerce')
            
            return df.dropna()
            
        except Exception:
            return None

    def get_next_1h_close_time(self) -> datetime:
        """Get the exact next 1H candle close time"""
        now = self.get_utc_now()
        
        # Next hour boundary (candles close at :00 minutes)
        next_hour = now.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
        return next_hour

    def is_candle_just_closed(self, candle_timestamp: datetime) -> bool:
        """Check if candle closed within last 5 minutes (immediate)"""
        now = self.get_utc_now()
        time_diff = now - candle_timestamp
        return time_diff.total_seconds() <= 300  # 5 minutes = immediate

    # ===== TREND DETECTION =====
    def find_higher_highs(self, df: pd.DataFrame, lookback: int = 20) -> List[int]:
        """Find higher highs - strict uptrend detection"""
        higher_highs = []
        
        for i in range(lookback, len(df)):
            current_high = df.iloc[i]['high']
            recent_highs = [df.iloc[j]['high'] for j in range(max(0, i-lookback), i)]
            if recent_highs and current_high > max(recent_highs):
                higher_highs.append(i)
        
        return higher_highs

    def find_lower_lows(self, df: pd.DataFrame, lookback: int = 20) -> List[int]:
        """Find lower lows - strict downtrend detection"""
        lower_lows = []
        
        for i in range(lookback, len(df)):
            current_low = df.iloc[i]['low']
            recent_lows = [df.iloc[j]['low'] for j in range(max(0, i-lookback), i)]
            if recent_lows and current_low < min(recent_lows):
                lower_lows.append(i)
        
        return lower_lows

    def find_equal_highs(self, df: pd.DataFrame, tolerance_pct: float = 0.1) -> List[int]:
        """Find Equal Highs pattern"""
        equal_highs = []
        
        if len(df) < 10:
            return equal_highs
        
        for i in range(5, len(df) - 1):
            current_high = df.iloc[i]['high']
            
            # Check if this is a local high
            is_local_high = (current_high >= df.iloc[i-1]['high'] and 
                           current_high >= df.iloc[i+1]['high'])
            
            if not is_local_high:
                continue
            
            # Look for another high within tolerance
            for j in range(max(0, i-10), i):
                other_high = df.iloc[j]['high']
                
                if j > 0 and j < len(df) - 1:
                    is_other_local_high = (other_high >= df.iloc[j-1]['high'] and 
                                         other_high >= df.iloc[j+1]['high'])
                    
                    if is_other_local_high:
                        diff_pct = abs(current_high - other_high) / current_high * 100
                        if diff_pct <= tolerance_pct:
                            equal_highs.append(i)
                            break
        
        return equal_highs

    def find_equal_lows(self, df: pd.DataFrame, tolerance_pct: float = 0.1) -> List[int]:
        """Find Equal Lows pattern"""
        equal_lows = []
        
        if len(df) < 10:
            return equal_lows
        
        for i in range(5, len(df) - 1):
            current_low = df.iloc[i]['low']
            
            # Check if this is a local low
            is_local_low = (current_low <= df.iloc[i-1]['low'] and 
                          current_low <= df.iloc[i+1]['low'])
            
            if not is_local_low:
                continue
            
            # Look for another low within tolerance
            for j in range(max(0, i-10), i):
                other_low = df.iloc[j]['low']
                
                if j > 0 and j < len(df) - 1:
                    is_other_local_low = (other_low <= df.iloc[j-1]['low'] and 
                                        other_low <= df.iloc[j+1]['low'])
                    
                    if is_other_local_low:
                        diff_pct = abs(current_low - other_low) / current_low * 100
                        if diff_pct <= tolerance_pct:
                            equal_lows.append(i)
                            break
        
        return equal_lows

    # ===== SINGLE-CANDLE PATTERNS (N) =====
    def is_hammer(self, row: pd.Series) -> bool:
        """Hammer pattern - bullish reversal (single-candle)"""
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - max(row['open'], row['close'])
        lower_shadow = min(row['open'], row['close']) - row['low']
        return (lower_shadow >= 2 * body and 
                upper_shadow <= 0.1 * body and 
                row['close'] > row['open'])

    def is_inverted_hammer(self, row: pd.Series) -> bool:
        """Inverted Hammer - bullish reversal (single-candle)"""
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - max(row['open'], row['close'])
        lower_shadow = min(row['open'], row['close']) - row['low']
        return (upper_shadow >= 2 * body and 
                lower_shadow <= 0.1 * body and 
                row['close'] > row['open'])

    def is_shooting_star(self, row: pd.Series) -> bool:
        """Shooting Star - bearish reversal (single-candle)"""
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - max(row['open'], row['close'])
        lower_shadow = min(row['open'], row['close']) - row['low']
        return (upper_shadow >= 2 * body and 
                lower_shadow <= 0.1 * body and 
                row['close'] < row['open'])

    def is_hanging_man(self, row: pd.Series) -> bool:
        """Hanging Man - bearish reversal (single-candle)"""
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - max(row['open'], row['close'])
        lower_shadow = min(row['open'], row['close']) - row['low']
        return (lower_shadow >= 2 * body and 
                upper_shadow <= 0.1 * body and 
                row['close'] < row['open'])

    def is_bullish_belt_hold(self, row: pd.Series) -> bool:
        """Bullish Belt Hold - bullish reversal (single-candle)"""
        body = abs(row['close'] - row['open'])
        total_range = row['high'] - row['low']
        
        # Long bullish candle that opens at low and has small upper shadow
        bullish = row['close'] > row['open']
        opens_at_low = abs(row['low'] - row['open']) / row['open'] < 0.001
        small_upper_shadow = (row['high'] - row['close']) < 0.2 * body
        long_body = body > 0.6 * total_range
        
        return bullish and opens_at_low and small_upper_shadow and long_body

    def is_bearish_belt_hold(self, row: pd.Series) -> bool:
        """Bearish Belt Hold - bearish reversal (single-candle)"""
        body = abs(row['close'] - row['open'])
        total_range = row['high'] - row['low']
        
        # Long bearish candle that opens at high and has small lower shadow
        bearish = row['close'] < row['open']
        opens_at_high = abs(row['high'] - row['open']) / row['open'] < 0.001
        small_lower_shadow = (row['close'] - row['low']) < 0.2 * body
        long_body = body > 0.6 * total_range
        
        return bearish and opens_at_high and small_lower_shadow and long_body

    # ===== TWO-CANDLE PATTERNS (N-1, N) =====
    def is_bullish_engulfing(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Engulfing - bullish reversal (two-candle)"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        return (prev['close'] < prev['open'] and  # Previous bearish
                curr['close'] > curr['open'] and  # Current bullish
                curr['open'] < prev['close'] and  # Current opens below prev close
                curr['close'] > prev['open'])     # Current closes above prev open

    def is_bearish_engulfing(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Engulfing - bearish reversal (two-candle)"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        return (prev['close'] > prev['open'] and  # Previous bullish
                curr['close'] < curr['open'] and  # Current bearish
                curr['open'] > prev['close'] and  # Current opens above prev close
                curr['close'] < prev['open'])     # Current closes below prev open

    def is_piercing_line(self, df: pd.DataFrame, idx: int) -> bool:
        """Piercing Line - bullish reversal (two-candle)"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        midpoint = (prev['open'] + prev['close']) / 2
        return (prev['close'] < prev['open'] and  # Previous bearish
                curr['open'] < prev['low'] and    # Gap down
                curr['close'] > midpoint and      # Close above midpoint
                curr['close'] < prev['open'] and  # Close below previous open
                curr['close'] > curr['open'])     # Current bullish

    def is_dark_cloud_cover(self, df: pd.DataFrame, idx: int) -> bool:
        """Dark Cloud Cover - bearish reversal (two-candle)"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        midpoint = (prev['open'] + prev['close']) / 2
        return (prev['close'] > prev['open'] and  # Previous bullish
                curr['open'] > prev['high'] and   # Gap up
                curr['close'] < midpoint and      # Close below midpoint
                curr['close'] > prev['open'] and  # Close above previous open
                curr['close'] < curr['open'])     # Current bearish

    def is_bullish_harami(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Harami - bullish reversal (two-candle)"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Previous bearish candle engulfs current bullish candle
        prev_bearish = prev['close'] < prev['open']
        curr_bullish = curr['close'] > curr['open']
        curr_inside = (curr['high'] < prev['high'] and 
                      curr['low'] > prev['low'])
        
        return prev_bearish and curr_bullish and curr_inside

    def is_bearish_harami(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Harami - bearish reversal (two-candle)"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Previous bullish candle engulfs current bearish candle
        prev_bullish = prev['close'] > prev['open']
        curr_bearish = curr['close'] < curr['open']
        curr_inside = (curr['high'] < prev['high'] and 
                      curr['low'] > prev['low'])
        
        return prev_bullish and curr_bearish and curr_inside

    def is_bullish_harami_cross(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Harami Cross - bullish reversal (two-candle)"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Previous bearish candle engulfs current doji
        prev_bearish = prev['close'] < prev['open']
        curr_doji = abs(curr['close'] - curr['open']) < (curr['high'] - curr['low']) * 0.1
        curr_inside = (curr['high'] < prev['high'] and 
                      curr['low'] > prev['low'])
        
        return prev_bearish and curr_doji and curr_inside

    def is_bearish_harami_cross(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Harami Cross - bearish reversal (two-candle)"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Previous bullish candle engulfs current doji
        prev_bullish = prev['close'] > prev['open']
        curr_doji = abs(curr['close'] - curr['open']) < (curr['high'] - curr['low']) * 0.1
        curr_inside = (curr['high'] < prev['high'] and 
                      curr['low'] > prev['low'])
        
        return prev_bullish and curr_doji and curr_inside

    def is_tweezer_top(self, df: pd.DataFrame, idx: int) -> bool:
        """Tweezer Top - bearish reversal (two-candle)"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Two candles with same high, first bullish, second bearish
        same_high = abs(prev['high'] - curr['high']) / prev['high'] < 0.001
        prev_bullish = prev['close'] > prev['open']
        curr_bearish = curr['close'] < curr['open']
        
        return same_high and prev_bullish and curr_bearish

    def is_tweezer_bottom(self, df: pd.DataFrame, idx: int) -> bool:
        """Tweezer Bottom - bullish reversal (two-candle)"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Two candles with same low, first bearish, second bullish
        same_low = abs(prev['low'] - curr['low']) / prev['low'] < 0.001
        prev_bearish = prev['close'] < prev['open']
        curr_bullish = curr['close'] > curr['open']
        
        return same_low and prev_bearish and curr_bullish

    def is_bullish_meeting_lines(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Meeting Lines - bullish reversal (two-candle)"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # First: bearish candle
        # Second: bullish candle with same close price
        prev_bearish = prev['close'] < prev['open']
        curr_bullish = curr['close'] > curr['open']
        same_close = abs(prev['close'] - curr['close']) / prev['close'] < 0.001
        
        return prev_bearish and curr_bullish and same_close

    def is_bearish_meeting_lines(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Meeting Lines - bearish reversal (two-candle)"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # First: bullish candle
        # Second: bearish candle with same close price
        prev_bullish = prev['close'] > prev['open']
        curr_bearish = curr['close'] < curr['open']
        same_close = abs(prev['close'] - curr['close']) / prev['close'] < 0.001
        
        return prev_bullish and curr_bearish and same_close

    def is_bullish_kicker(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Kicker - bullish reversal (two-candle)"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Previous: bearish candle
        # Current: bullish candle with gap up open
        prev_bearish = prev['close'] < prev['open']
        curr_bullish = curr['close'] > curr['open']
        gap_up_open = curr['open'] > prev['open']
        
        return prev_bearish and curr_bullish and gap_up_open

    def is_bearish_kicker(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Kicker - bearish reversal (two-candle)"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Previous: bullish candle
        # Current: bearish candle with gap down open
        prev_bullish = prev['close'] > prev['open']
        curr_bearish = curr['close'] < curr['open']
        gap_down_open = curr['open'] < prev['open']
        
        return prev_bullish and curr_bearish and gap_down_open

    def is_bullish_homing_pigeon(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Homing Pigeon - bullish reversal (two-candle)"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Two bearish candles, second inside first
        prev_bearish = prev['close'] < prev['open']
        curr_bearish = curr['close'] < curr['open']
        curr_inside = (curr['high'] < prev['high'] and 
                      curr['low'] > prev['low'])
        curr_smaller = abs(curr['close'] - curr['open']) < abs(prev['close'] - prev['open'])
        
        return prev_bearish and curr_bearish and curr_inside and curr_smaller

    def is_bullish_on_neck_line(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish On-Neck Line - bullish reversal (two-candle)"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # First: bearish candle
        # Second: bullish candle that closes at previous low
        prev_bearish = prev['close'] < prev['open']
        curr_bullish = curr['close'] > curr['open']
        on_neck = abs(curr['close'] - prev['low']) / prev['low'] < 0.001
        
        return prev_bearish and curr_bullish and on_neck

    def is_bearish_on_neck_line(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish On-Neck Line - bearish continuation (two-candle)"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # First: bearish candle
        # Second: bullish candle that closes at previous low
        prev_bearish = prev['close'] < prev['open']
        curr_bullish = curr['close'] > curr['open']
        on_neck = abs(curr['close'] - prev['low']) / prev['low'] < 0.001
        
        return prev_bearish and curr_bullish and on_neck

    def is_bullish_separating_lines(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Separating Lines - bullish continuation (two-candle)"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # First: bearish candle
        # Second: bullish candle with same open
        prev_bearish = prev['close'] < prev['open']
        curr_bullish = curr['close'] > curr['open']
        same_open = abs(prev['open'] - curr['open']) / prev['open'] < 0.001
        
        return prev_bearish and curr_bullish and same_open

    def is_bearish_separating_lines(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Separating Lines - bearish continuation (two-candle)"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # First: bullish candle
        # Second: bearish candle with same open
        prev_bullish = prev['close'] > prev['open']
        curr_bearish = curr['close'] < curr['open']
        same_open = abs(prev['open'] - curr['open']) / prev['open'] < 0.001
        
        return prev_bullish and curr_bearish and same_open

    # ===== THREE-CANDLE PATTERNS (N-2, N-1, N) =====
    def is_morning_star(self, df: pd.DataFrame, idx: int) -> bool:
        """Morning Star - bullish reversal (three-candle)"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First candle: bearish
        # Second candle: small body (gap down)
        # Third candle: bullish (closes above first candle's midpoint)
        first_bearish = first['close'] < first['open']
        second_small = abs(second['close'] - second['open']) < abs(first['close'] - first['open']) * 0.3
        third_bullish = third['close'] > third['open']
        third_recovery = third['close'] > (first['open'] + first['close']) / 2
        
        return first_bearish and second_small and third_bullish and third_recovery

    def is_evening_star(self, df: pd.DataFrame, idx: int) -> bool:
        """Evening Star - bearish reversal (three-candle)"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First candle: bullish
        # Second candle: small body (gap up)
        # Third candle: bearish (closes below first candle's midpoint)
        first_bullish = first['close'] > first['open']
        second_small = abs(second['close'] - second['open']) < abs(first['close'] - first['open']) * 0.3
        third_bearish = third['close'] < third['open']
        third_decline = third['close'] < (first['open'] + first['close']) / 2
        
        return first_bullish and second_small and third_bearish and third_decline

    def is_morning_doji_star(self, df: pd.DataFrame, idx: int) -> bool:
        """Morning Doji Star - bullish reversal (three-candle)"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First candle: bearish
        # Second candle: doji (gap down)
        # Third candle: bullish (closes above first candle's midpoint)
        first_bearish = first['close'] < first['open']
        second_doji = abs(second['close'] - second['open']) < (second['high'] - second['low']) * 0.1
        third_bullish = third['close'] > third['open']
        third_recovery = third['close'] > (first['open'] + first['close']) / 2
        
        return first_bearish and second_doji and third_bullish and third_recovery

    def is_evening_doji_star(self, df: pd.DataFrame, idx: int) -> bool:
        """Evening Doji Star - bearish reversal (three-candle)"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First candle: bullish
        # Second candle: doji (gap up)
        # Third candle: bearish (closes below first candle's midpoint)
        first_bullish = first['close'] > first['open']
        second_doji = abs(second['close'] - second['open']) < (second['high'] - second['low']) * 0.1
        third_bearish = third['close'] < third['open']
        third_decline = third['close'] < (first['open'] + first['close']) / 2
        
        return first_bullish and second_doji and third_bearish and third_decline

    def is_three_white_soldiers(self, df: pd.DataFrame, idx: int) -> bool:
        """Three White Soldiers - bullish reversal (three-candle)"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # Three consecutive bullish candles, each opening within previous candle's body
        # and closing higher than previous close
        first_bullish = first['close'] > first['open']
        second_bullish = second['close'] > second['open']
        third_bullish = third['close'] > third['open']
        
        second_open_inside = second['open'] > first['open'] and second['open'] < first['close']
        third_open_inside = third['open'] > second['open'] and third['open'] < second['close']
        
        higher_closes = second['close'] > first['close'] and third['close'] > second['close']
        
        return first_bullish and second_bullish and third_bullish and second_open_inside and third_open_inside and higher_closes

    def is_three_black_crows(self, df: pd.DataFrame, idx: int) -> bool:
        """Three Black Crows - bearish reversal (three-candle)"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # Three consecutive bearish candles, each opening within previous candle's body
        # and closing lower than previous close
        first_bearish = first['close'] < first['open']
        second_bearish = second['close'] < second['open']
        third_bearish = third['close'] < third['open']
        
        second_open_inside = second['open'] < first['open'] and second['open'] > first['close']
        third_open_inside = third['open'] < second['open'] and third['open'] > second['close']
        
        lower_closes = second['close'] < first['close'] and third['close'] < second['close']
        
        return first_bearish and second_bearish and third_bearish and second_open_inside and third_open_inside and lower_closes

    def is_three_inside_up(self, df: pd.DataFrame, idx: int) -> bool:
        """Three Inside Up - bullish reversal (three-candle)"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bearish candle
        # Second: bullish harami
        # Third: bullish confirmation (close above second's close)
        first_bearish = first['close'] < first['open']
        second_bullish = second['close'] > second['open']
        second_inside = second['high'] < first['high'] and second['low'] > first['low']
        third_bullish = third['close'] > third['open']
        third_confirm = third['close'] > second['close']
        
        return first_bearish and second_bullish and second_inside and third_bullish and third_confirm

    def is_three_inside_down(self, df: pd.DataFrame, idx: int) -> bool:
        """Three Inside Down - bearish reversal (three-candle)"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bullish candle
        # Second: bearish harami
        # Third: bearish confirmation (close below second's close)
        first_bullish = first['close'] > first['open']
        second_bearish = second['close'] < second['open']
        second_inside = second['high'] < first['high'] and second['low'] > first['low']
        third_bearish = third['close'] < third['open']
        third_confirm = third['close'] < second['close']
        
        return first_bullish and second_bearish and second_inside and third_bearish and third_confirm

    def is_three_outside_up(self, df: pd.DataFrame, idx: int) -> bool:
        """Three Outside Up - bullish reversal (three-candle)"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bearish candle
        # Second: bullish engulfing
        # Third: bullish confirmation (close above second's close)
        first_bearish = first['close'] < first['open']
        second_bullish = second['close'] > second['open']
        second_engulf = second['open'] < first['close'] and second['close'] > first['open']
        third_bullish = third['close'] > third['open']
        third_confirm = third['close'] > second['close']
        
        return first_bearish and second_bullish and second_engulf and third_bullish and third_confirm

    def is_three_outside_down(self, df: pd.DataFrame, idx: int) -> bool:
        """Three Outside Down - bearish reversal (three-candle)"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bullish candle
        # Second: bearish engulfing
        # Third: bearish confirmation (close below second's close)
        first_bullish = first['close'] > first['open']
        second_bearish = second['close'] < second['open']
        second_engulf = second['open'] > first['close'] and second['close'] < first['open']
        third_bearish = third['close'] < third['open']
        third_confirm = third['close'] < second['close']
        
        return first_bullish and second_bearish and second_engulf and third_bearish and third_confirm

    def is_bullish_abandoned_baby(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Abandoned Baby - bullish reversal (three-candle)"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bearish candle
        # Second: doji with gaps on both sides
        # Third: bullish candle
        first_bearish = first['close'] < first['open']
        second_doji = abs(second['close'] - second['open']) < (second['high'] - second['low']) * 0.1
        gap_down = second['high'] < first['low']
        gap_up = second['low'] > third['high']
        third_bullish = third['close'] > third['open']
        
        return first_bearish and second_doji and gap_down and gap_up and third_bullish

    def is_bearish_abandoned_baby(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Abandoned Baby - bearish reversal (three-candle)"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bullish candle
        # Second: doji with gaps on both sides
        # Third: bearish candle
        first_bullish = first['close'] > first['open']
        second_doji = abs(second['close'] - second['open']) < (second['high'] - second['low']) * 0.1
        gap_up = second['low'] > first['high']
        gap_down = second['high'] < third['low']
        third_bearish = third['close'] < third['open']
        
        return first_bullish and second_doji and gap_up and gap_down and third_bearish

    def is_bullish_tasuki_gap(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Tasuki Gap - bullish continuation (three-candle)"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bullish candle
        # Second: bullish candle with gap up
        # Third: bearish candle that closes in the gap
        first_bullish = first['close'] > first['open']
        second_bullish = second['close'] > second['open']
        gap_up = second['low'] > first['high']
        third_bearish = third['close'] < third['open']
        closes_in_gap = third['close'] < second['low'] and third['close'] > first['high']
        
        return first_bullish and second_bullish and gap_up and third_bearish and closes_in_gap

    def is_bearish_tasuki_gap(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Tasuki Gap - bearish continuation (three-candle)"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bearish candle
        # Second: bearish candle with gap down
        # Third: bullish candle that closes in the gap
        first_bearish = first['close'] < first['open']
        second_bearish = second['close'] < second['open']
        gap_down = second['high'] < first['low']
        third_bullish = third['close'] > third['open']
        closes_in_gap = third['close'] > second['high'] and third['close'] < first['low']
        
        return first_bearish and second_bearish and gap_down and third_bullish and closes_in_gap

    def is_bullish_stick_sandwich(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Stick Sandwich - bullish reversal (three-candle)"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bullish candle
        # Second: bearish candle
        # Third: bullish candle with close equal to first close
        first_bullish = first['close'] > first['open']
        second_bearish = second['close'] < second['open']
        third_bullish = third['close'] > third['open']
        same_close = abs(first['close'] - third['close']) / first['close'] < 0.001
        
        return first_bullish and second_bearish and third_bullish and same_close

    def is_bearish_stick_sandwich(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Stick Sandwich - bearish reversal (three-candle)"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bearish candle
        # Second: bullish candle
        # Third: bearish candle with close equal to first close
        first_bearish = first['close'] < first['open']
        second_bullish = second['close'] > second['open']
        third_bearish = third['close'] < third['open']
        same_close = abs(first['close'] - third['close']) / first['close'] < 0.001
        
        return first_bearish and second_bullish and third_bearish and same_close

    def is_bullish_tri_star_doji(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Tri-Star Doji - bullish reversal (three-candle)"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # Three consecutive dojis
        first_doji = abs(first['close'] - first['open']) < (first['high'] - first['low']) * 0.1
        second_doji = abs(second['close'] - second['open']) < (second['high'] - second['low']) * 0.1
        third_doji = abs(third['close'] - third['open']) < (third['high'] - third['low']) * 0.1
        
        # Middle doji lower than others
        middle_lower = second['close'] < first['close'] and second['close'] < third['close']
        
        return first_doji and second_doji and third_doji and middle_lower

    def is_bearish_tri_star_doji(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Tri-Star Doji - bearish reversal (three-candle)"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # Three consecutive dojis
        first_doji = abs(first['close'] - first['open']) < (first['high'] - first['low']) * 0.1
        second_doji = abs(second['close'] - second['open']) < (second['high'] - second['low']) * 0.1
        third_doji = abs(third['close'] - third['open']) < (third['high'] - third['low']) * 0.1
        
        # Middle doji higher than others
        middle_higher = second['close'] > first['close'] and second['close'] > third['close']
        
        return first_doji and second_doji and third_doji and middle_higher

    def is_bullish_hikkake(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Hikkake - bullish reversal (three-candle)"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # Inside bar followed by downward breakout, then upward reversal
        inside_bar = second['high'] < first['high'] and second['low'] > first['low']
        downward_breakout = third['low'] < second['low']
        upward_reversal = third['close'] > second['high']
        
        return inside_bar and downward_breakout and upward_reversal

    # ===== FOUR-CANDLE PATTERNS (N-3, N-2, N-1, N) =====
    def is_bullish_three_line_strike(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Three Line Strike - bullish reversal (four-candle)"""
        if idx < 3:
            return False
        first, second, third, fourth = df.iloc[idx-3], df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # Three bullish candles followed by one bearish that engulfs all three
        first_bullish = first['close'] > first['open']
        second_bullish = second['close'] > second['open'] and second['close'] > first['close']
        third_bullish = third['close'] > third['open'] and third['close'] > second['close']
        fourth_bearish = fourth['close'] < fourth['open']
        fourth_engulfs = fourth['open'] > third['close'] and fourth['close'] < first['open']
        
        return first_bullish and second_bullish and third_bullish and fourth_bearish and fourth_engulfs

    def is_bearish_three_line_strike(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Three Line Strike - bearish reversal (four-candle)"""
        if idx < 3:
            return False
        first, second, third, fourth = df.iloc[idx-3], df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # Three bearish candles followed by one bullish that engulfs all three
        first_bearish = first['close'] < first['open']
        second_bearish = second['close'] < second['open'] and second['close'] < first['close']
        third_bearish = third['close'] < third['open'] and third['close'] < second['close']
        fourth_bullish = fourth['close'] > fourth['open']
        fourth_engulfs = fourth['open'] < third['close'] and fourth['close'] > first['open']
        
        return first_bearish and second_bearish and third_bearish and fourth_bullish and fourth_engulfs

    # ===== FIVE-CANDLE PATTERNS (N-4, N-3, N-2, N-1, N) =====
    def is_bullish_breakaway(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Breakaway - bullish reversal (five-candle)"""
        if idx < 4:
            return False
        first, second, third, fourth, fifth = df.iloc[idx-4], df.iloc[idx-3], df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bearish candle
        # Second: bearish gap down
        # Third & Fourth: small candles
        # Fifth: bullish candle closing above second's open
        first_bearish = first['close'] < first['open']
        gap_down = second['high'] < first['low']
        second_bearish = second['close'] < second['open']
        small_bodies = (abs(third['close'] - third['open']) < abs(first['close'] - first['open']) * 0.5 and
                       abs(fourth['close'] - fourth['open']) < abs(first['close'] - first['open']) * 0.5)
        fifth_bullish = fifth['close'] > fifth['open']
        fifth_close_above = fifth['close'] > second['open']
        
        return first_bearish and gap_down and second_bearish and small_bodies and fifth_bullish and fifth_close_above

    def is_bearish_breakaway(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Breakaway - bearish reversal (five-candle)"""
        if idx < 4:
            return False
        first, second, third, fourth, fifth = df.iloc[idx-4], df.iloc[idx-3], df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bullish candle
        # Second: bullish gap up
        # Third & Fourth: small candles
        # Fifth: bearish candle closing below second's open
        first_bullish = first['close'] > first['open']
        gap_up = second['low'] > first['high']
        second_bullish = second['close'] > second['open']
        small_bodies = (abs(third['close'] - third['open']) < abs(first['close'] - first['open']) * 0.5 and
                       abs(fourth['close'] - fourth['open']) < abs(first['close'] - first['open']) * 0.5)
        fifth_bearish = fifth['close'] < fifth['open']
        fifth_close_below = fifth['close'] < second['open']
        
        return first_bullish and gap_up and second_bullish and small_bodies and fifth_bearish and fifth_close_below

    def detect_patterns_on_last_candle(self, symbol: str, df: pd.DataFrame) -> List[Dict]:
        """Detect patterns on the last closed 1H candle - PROPER DETECTION"""
        patterns = []
        
        if len(df) < 21:
            return patterns
        
        # Get the last completed candle (N)
        last_idx = len(df) - 2  # -2 because last might still be forming
        last_candle = df.iloc[last_idx]
        
        # Only process if candle just closed (within 5 minutes)
        if not self.is_candle_just_closed(last_candle['timestamp']):
            return patterns
        
        # Find market structure
        higher_highs = self.find_higher_highs(df)
        lower_lows = self.find_lower_lows(df)
        equal_highs = self.find_equal_highs(df)
        equal_lows = self.find_equal_lows(df)
        
        # BEARISH patterns at higher highs only
        if last_idx in higher_highs:
            if last_idx in equal_highs:
                patterns.append({
                    'symbol': symbol,
                    'pattern': 'Equal Highs',
                    'type': 'BEARISH',
                    'location': 'Higher High',
                    'timestamp': last_candle['timestamp'],
                    'price': last_candle['close'],
                    'volume': int(last_candle['volume'])
                })
            
            # 1️⃣ SINGLE-CANDLE PATTERNS (Check candle N only)
            single_candle_bearish = [
                (self.is_shooting_star(last_candle), 'Shooting Star'),
                (self.is_hanging_man(last_candle), 'Hanging Man'),
                (self.is_bearish_belt_hold(last_candle), 'Bearish Belt Hold')
            ]
            
            for condition, pattern_name in single_candle_bearish:
                if condition:
                    patterns.append({
                        'symbol': symbol,
                        'pattern': pattern_name,
                        'type': 'BEARISH',
                        'location': 'Higher High',
                        'timestamp': last_candle['timestamp'],
                        'price': last_candle['close'],
                        'volume': int(last_candle['volume'])
                    })
            
            # 2️⃣ TWO-CANDLE PATTERNS (Check candles N-1, N)
            if last_idx >= 1:
                two_candle_bearish = [
                    (self.is_bearish_engulfing(df, last_idx), 'Bearish Engulfing'),
                    (self.is_dark_cloud_cover(df, last_idx), 'Dark Cloud Cover'),
                    (self.is_bearish_harami(df, last_idx), 'Bearish Harami'),
                    (self.is_bearish_harami_cross(df, last_idx), 'Bearish Harami Cross'),
                    (self.is_tweezer_top(df, last_idx), 'Tweezer Top'),
                    (self.is_bearish_meeting_lines(df, last_idx), 'Bearish Meeting Lines'),
                    (self.is_bearish_kicker(df, last_idx), 'Bearish Kicker'),
                    (self.is_bearish_on_neck_line(df, last_idx), 'Bearish On-Neck Line'),
                    (self.is_bearish_separating_lines(df, last_idx), 'Bearish Separating Lines')
                ]
                
                for condition, pattern_name in two_candle_bearish:
                    if condition:
                        patterns.append({
                            'symbol': symbol,
                            'pattern': pattern_name,
                            'type': 'BEARISH',
                            'location': 'Higher High',
                            'timestamp': last_candle['timestamp'],
                            'price': last_candle['close'],
                            'volume': int(last_candle['volume'])
                        })
            
            # 3️⃣ THREE-CANDLE PATTERNS (Check candles N-2, N-1, N)
            if last_idx >= 2:
                three_candle_bearish = [
                    (self.is_evening_star(df, last_idx), 'Evening Star'),
                    (self.is_evening_doji_star(df, last_idx), 'Evening Doji Star'),
                    (self.is_three_black_crows(df, last_idx), 'Three Black Crows'),
                    (self.is_three_inside_down(df, last_idx), 'Three Inside Down'),
                    (self.is_three_outside_down(df, last_idx), 'Three Outside Down'),
                    (self.is_bearish_abandoned_baby(df, last_idx), 'Bearish Abandoned Baby'),
                    (self.is_bearish_tasuki_gap(df, last_idx), 'Bearish Tasuki Gap'),
                    (self.is_bearish_stick_sandwich(df, last_idx), 'Bearish Stick Sandwich'),
                    (self.is_bearish_tri_star_doji(df, last_idx), 'Bearish Tri-Star Doji')
                ]
                
                for condition, pattern_name in three_candle_bearish:
                    if condition:
                        patterns.append({
                            'symbol': symbol,
                            'pattern': pattern_name,
                            'type': 'BEARISH',
                            'location': 'Higher High',
                            'timestamp': last_candle['timestamp'],
                            'price': last_candle['close'],
                            'volume': int(last_candle['volume'])
                        })
            
            # 4️⃣ FOUR-CANDLE PATTERNS (Check candles N-3, N-2, N-1, N)
            if last_idx >= 3:
                four_candle_bearish = [
                    (self.is_bearish_three_line_strike(df, last_idx), 'Bearish Three Line Strike')
                ]
                
                for condition, pattern_name in four_candle_bearish:
                    if condition:
                        patterns.append({
                            'symbol': symbol,
                            'pattern': pattern_name,
                            'type': 'BEARISH',
                            'location': 'Higher High',
                            'timestamp': last_candle['timestamp'],
                            'price': last_candle['close'],
                            'volume': int(last_candle['volume'])
                        })
            
            # 5️⃣ FIVE-CANDLE PATTERNS (Check candles N-4, N-3, N-2, N-1, N)
            if last_idx >= 4:
                five_candle_bearish = [
                    (self.is_bearish_breakaway(df, last_idx), 'Bearish Breakaway')
                ]
                
                for condition, pattern_name in five_candle_bearish:
                    if condition:
                        patterns.append({
                            'symbol': symbol,
                            'pattern': pattern_name,
                            'type': 'BEARISH',
                            'location': 'Higher High',
                            'timestamp': last_candle['timestamp'],
                            'price': last_candle['close'],
                            'volume': int(last_candle['volume'])
                        })
        
        # BULLISH patterns at lower lows only
        if last_idx in lower_lows:
            if last_idx in equal_lows:
                patterns.append({
                    'symbol': symbol,
                    'pattern': 'Equal Lows',
                    'type': 'BULLISH',
                    'location': 'Lower Low',
                    'timestamp': last_candle['timestamp'],
                    'price': last_candle['close'],
                    'volume': int(last_candle['volume'])
                })
            
            # 1️⃣ SINGLE-CANDLE PATTERNS (Check candle N only)
            single_candle_bullish = [
                (self.is_hammer(last_candle), 'Hammer'),
                (self.is_inverted_hammer(last_candle), 'Inverted Hammer'),
                (self.is_bullish_belt_hold(last_candle), 'Bullish Belt Hold')
            ]
            
            for condition, pattern_name in single_candle_bullish:
                if condition:
                    patterns.append({
                        'symbol': symbol,
                        'pattern': pattern_name,
                        'type': 'BULLISH',
                        'location': 'Lower Low',
                        'timestamp': last_candle['timestamp'],
                        'price': last_candle['close'],
                        'volume': int(last_candle['volume'])
                    })
            
            # 2️⃣ TWO-CANDLE PATTERNS (Check candles N-1, N)
            if last_idx >= 1:
                two_candle_bullish = [
                    (self.is_bullish_engulfing(df, last_idx), 'Bullish Engulfing'),
                    (self.is_piercing_line(df, last_idx), 'Piercing Line'),
                    (self.is_bullish_harami(df, last_idx), 'Bullish Harami'),
                    (self.is_bullish_harami_cross(df, last_idx), 'Bullish Harami Cross'),
                    (self.is_tweezer_bottom(df, last_idx), 'Tweezer Bottom'),
                    (self.is_bullish_meeting_lines(df, last_idx), 'Bullish Meeting Lines'),
                    (self.is_bullish_kicker(df, last_idx), 'Bullish Kicker'),
                    (self.is_bullish_homing_pigeon(df, last_idx), 'Bullish Homing Pigeon'),
                    (self.is_bullish_on_neck_line(df, last_idx), 'Bullish On-Neck Line'),
                    (self.is_bullish_separating_lines(df, last_idx), 'Bullish Separating Lines')
                ]
                
                for condition, pattern_name in two_candle_bullish:
                    if condition:
                        patterns.append({
                            'symbol': symbol,
                            'pattern': pattern_name,
                            'type': 'BULLISH',
                            'location': 'Lower Low',
                            'timestamp': last_candle['timestamp'],
                            'price': last_candle['close'],
                            'volume': int(last_candle['volume'])
                        })
            
            # 3️⃣ THREE-CANDLE PATTERNS (Check candles N-2, N-1, N)
            if last_idx >= 2:
                three_candle_bullish = [
                    (self.is_morning_star(df, last_idx), 'Morning Star'),
                    (self.is_morning_doji_star(df, last_idx), 'Morning Doji Star'),
                    (self.is_three_white_soldiers(df, last_idx), 'Three White Soldiers'),
                    (self.is_three_inside_up(df, last_idx), 'Three Inside Up'),
                    (self.is_three_outside_up(df, last_idx), 'Three Outside Up'),
                    (self.is_bullish_abandoned_baby(df, last_idx), 'Bullish Abandoned Baby'),
                    (self.is_bullish_tasuki_gap(df, last_idx), 'Bullish Tasuki Gap'),
                    (self.is_bullish_stick_sandwich(df, last_idx), 'Bullish Stick Sandwich'),
                    (self.is_bullish_tri_star_doji(df, last_idx), 'Bullish Tri-Star Doji'),
                    (self.is_bullish_hikkake(df, last_idx), 'Bullish Hikkake')
                ]
                
                for condition, pattern_name in three_candle_bullish:
                    if condition:
                        patterns.append({
                            'symbol': symbol,
                            'pattern': pattern_name,
                            'type': 'BULLISH',
                            'location': 'Lower Low',
                            'timestamp': last_candle['timestamp'],
                            'price': last_candle['close'],
                            'volume': int(last_candle['volume'])
                        })
            
            # 4️⃣ FOUR-CANDLE PATTERNS (Check candles N-3, N-2, N-1, N)
            if last_idx >= 3:
                four_candle_bullish = [
                    (self.is_bullish_three_line_strike(df, last_idx), 'Bullish Three Line Strike')
                ]
                
                for condition, pattern_name in four_candle_bullish:
                    if condition:
                        patterns.append({
                            'symbol': symbol,
                            'pattern': pattern_name,
                            'type': 'BULLISH',
                            'location': 'Lower Low',
                            'timestamp': last_candle['timestamp'],
                            'price': last_candle['close'],
                            'volume': int(last_candle['volume'])
                        })
            
            # 5️⃣ FIVE-CANDLE PATTERNS (Check candles N-4, N-3, N-2, N-1, N)
            if last_idx >= 4:
                five_candle_bullish = [
                    (self.is_bullish_breakaway(df, last_idx), 'Bullish Breakaway')
                ]
                
                for condition, pattern_name in five_candle_bullish:
                    if condition:
                        patterns.append({
                            'symbol': symbol,
                            'pattern': pattern_name,
                            'type': 'BULLISH',
                            'location': 'Lower Low',
                            'timestamp': last_candle['timestamp'],
                            'price': last_candle['close'],
                            'volume': int(last_candle['volume'])
                        })
        
        return patterns

    def process_symbol(self, symbol: str) -> List[Dict]:
        """Process a single symbol for pattern detection"""
        try:
            df = self.get_kline_data(symbol, limit=100)
            if df is None or len(df) < 21:
                return []
            
            return self.detect_patterns_on_last_candle(symbol, df)
            
        except Exception:
            return []

    def run_detection(self):
        """Main detection loop"""
        print("🚀 Starting 1H Proper Pattern Detector...")
        print("⏰ Checking for patterns on just-closed 1H candles")
        print("📊 Bearish patterns at Higher Highs only")
        print("📈 Bullish patterns at Lower Lows only")
        print("=" * 80)
        
        while True:
            try:
                # Get symbols
                symbols = self.get_top_500_usdt_pairs()
                
                # Process symbols in parallel
                all_patterns = []
                with ThreadPoolExecutor(max_workers=20) as executor:
                    future_to_symbol = {executor.submit(self.process_symbol, symbol): symbol 
                                      for symbol in symbols}
                    
                    for future in as_completed(future_to_symbol):
                        patterns = future.result()
                        all_patterns.extend(patterns)
                
                # Display results
                if all_patterns:
                    self.clear_screen()
                    print(f"🎯 PATTERNS DETECTED - {self.get_utc_now().strftime('%Y-%m-%d %H:%M:%S')} UTC")
                    print("=" * 80)
                    
                    for pattern in all_patterns:
                        emoji = "🔴" if pattern['type'] == 'BEARISH' else "🟢"
                        print(f"{emoji} {pattern['symbol']} | {pattern['pattern']} | {pattern['type']} | {pattern['location']}")
                        print(f"   💰 Price: ${pattern['price']:.4f} | 📊 Volume: {pattern['volume']:,}")
                        print(f"   ⏰ Time: {pattern['timestamp'].strftime('%Y-%m-%d %H:%M')} UTC")
                        print("-" * 80)
                    
                    print(f"\n✅ Total patterns found: {len(all_patterns)}")
                else:
                    print(f"⏳ No patterns detected - {self.get_utc_now().strftime('%H:%M:%S')} UTC")
                
                # Wait for next check (every 30 seconds)
                time.sleep(30)
                
            except KeyboardInterrupt:
                print("\n🛑 Detection stopped by user")
                break
            except Exception as e:
                print(f"❌ Error in main loop: {e}")
                time.sleep(30)

if __name__ == "__main__":
    detector = ProperPatternDetector()
    detector.run_detection()
