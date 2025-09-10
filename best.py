import requests
import pandas as pd
import numpy as np
import time
from datetime import datetime, timedelta, timezone
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, List, Optional, Tuple

class StrictPatternDetector:
    def __init__(self):
        self.base_url = "https://api.binance.com/api/v3"
        self.timeframes = {
            '1h': {'interval': '1h', 'minutes': 60},
            '2h': {'interval': '2h', 'minutes': 120}, 
            '3h': {'interval': '3h', 'minutes': 180},
            '4h': {'interval': '4h', 'minutes': 240},
            '6h': {'interval': '6h', 'minutes': 360},
            '12h': {'interval': '12h', 'minutes': 720},
            '1d': {'interval': '1d', 'minutes': 1440}
        }
        self.processed_candles = set()
        
    def get_utc_now(self) -> datetime:
        return datetime.now(timezone.utc)
    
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
                        float(ticker['quoteVolume']) > 100000):  # Min volume filter
                        usdt_pairs.append({
                            'symbol': ticker['symbol'],
                            'volume': float(ticker['quoteVolume'])
                        })
                
                # Sort by volume (descending) and take top 500
                usdt_pairs.sort(key=lambda x: x['volume'], reverse=True)
                top_pairs = [pair['symbol'] for pair in usdt_pairs[:500]]
                
                print(f"✅ Found {len(top_pairs)} valid USDT pairs")
                return top_pairs
            
        except Exception as e:
            print(f"❌ Error fetching pairs: {e}")
        
        # Fallback to major pairs
        return [
            'BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'XRPUSDT', 'ADAUSDT',
            'DOGEUSDT', 'SOLUSDT', 'TRXUSDT', 'DOTUSDT', 'MATICUSDT',
            'LTCUSDT', 'AVAXUSDT', 'LINKUSDT', 'ATOMUSDT', 'UNIUSDT'
        ]

    def get_kline_data(self, symbol: str, timeframe: str, limit: int = 100) -> Optional[pd.DataFrame]:
        """Get candlestick data for symbol and timeframe"""
        try:
            response = requests.get(f"{self.base_url}/klines", params={
                'symbol': symbol,
                'interval': timeframe,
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

    # ===== TREND DETECTION =====
    def find_higher_highs(self, df: pd.DataFrame, lookback: int = 20) -> List[int]:
        """Find higher highs - strict uptrend detection"""
        higher_highs = []
        
        for i in range(lookback, len(df)):
            current_high = df.iloc[i]['high']
            
            # Check for higher high
            recent_highs = [df.iloc[j]['high'] for j in range(max(0, i-lookback), i)]
            if recent_highs and current_high > max(recent_highs):
                higher_highs.append(i)
        
        return higher_highs

    def find_lower_lows(self, df: pd.DataFrame, lookback: int = 20) -> List[int]:
        """Find lower lows - strict downtrend detection"""
        lower_lows = []
        
        for i in range(lookback, len(df)):
            current_low = df.iloc[i]['low']
            
            # Check for lower low
            recent_lows = [df.iloc[j]['low'] for j in range(max(0, i-lookback), i)]
            if recent_lows and current_low < min(recent_lows):
                lower_lows.append(i)
        
        return lower_lows

    # ===== CUSTOM PATTERNS =====
    def find_equal_highs(self, df: pd.DataFrame, tolerance_pct: float = 0.1) -> List[int]:
        """Find Equal Highs pattern - bearish signal"""
        equal_highs = []
        
        if len(df) < 10:
            return equal_highs
        
        # Look for recent highs that are approximately equal
        for i in range(5, len(df) - 1):
            current_high = df.iloc[i]['high']
            
            # Check if this is a local high
            is_local_high = (current_high >= df.iloc[i-1]['high'] and 
                           current_high >= df.iloc[i+1]['high'])
            
            if not is_local_high:
                continue
            
            # Look for another high within tolerance in recent candles
            for j in range(max(0, i-10), i):
                other_high = df.iloc[j]['high']
                
                # Check if other point is also a local high
                if j > 0 and j < len(df) - 1:
                    is_other_local_high = (other_high >= df.iloc[j-1]['high'] and 
                                         other_high >= df.iloc[j+1]['high'])
                    
                    if is_other_local_high:
                        # Check if highs are approximately equal
                        diff_pct = abs(current_high - other_high) / current_high * 100
                        if diff_pct <= tolerance_pct:
                            equal_highs.append(i)
                            break
        
        return equal_highs

    def find_equal_lows(self, df: pd.DataFrame, tolerance_pct: float = 0.1) -> List[int]:
        """Find Equal Lows pattern - bullish signal"""
        equal_lows = []
        
        if len(df) < 10:
            return equal_lows
        
        # Look for recent lows that are approximately equal
        for i in range(5, len(df) - 1):
            current_low = df.iloc[i]['low']
            
            # Check if this is a local low
            is_local_low = (current_low <= df.iloc[i-1]['low'] and 
                          current_low <= df.iloc[i+1]['low'])
            
            if not is_local_low:
                continue
            
            # Look for another low within tolerance in recent candles
            for j in range(max(0, i-10), i):
                other_low = df.iloc[j]['low']
                
                # Check if other point is also a local low
                if j > 0 and j < len(df) - 1:
                    is_other_local_low = (other_low <= df.iloc[j-1]['low'] and 
                                        other_low <= df.iloc[j+1]['low'])
                    
                    if is_other_local_low:
                        # Check if lows are approximately equal
                        diff_pct = abs(current_low - other_low) / current_low * 100
                        if diff_pct <= tolerance_pct:
                            equal_lows.append(i)
                            break
        
        return equal_lows

    # ===== BEARISH PATTERNS (ONLY AT HIGHER HIGHS) =====
    def is_shooting_star(self, row: pd.Series) -> bool:
        """Shooting Star - bearish reversal"""
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - max(row['open'], row['close'])
        lower_shadow = min(row['open'], row['close']) - row['low']
        return (upper_shadow >= 2 * body and lower_shadow <= 0.1 * body and row['close'] < row['open'])

    def is_hanging_man(self, row: pd.Series) -> bool:
        """Hanging Man - bearish reversal"""
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - max(row['open'], row['close'])
        lower_shadow = min(row['open'], row['close']) - row['low']
        return (lower_shadow >= 2 * body and upper_shadow <= 0.1 * body and row['close'] < row['open'])

    def is_bearish_engulfing(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Engulfing - bearish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        return (prev['close'] > prev['open'] and curr['close'] < curr['open'] and
                curr['open'] > prev['close'] and curr['close'] < prev['open'])

    def is_dark_cloud_cover(self, df: pd.DataFrame, idx: int) -> bool:
        """Dark Cloud Cover - bearish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        midpoint = (prev['open'] + prev['close']) / 2
        return (prev['close'] > prev['open'] and  # Previous bullish
                curr['open'] > prev['high'] and    # Gap up
                curr['close'] < midpoint and       # Close below midpoint
                curr['close'] < curr['open'])      # Current bearish

    def is_evening_star(self, df: pd.DataFrame, idx: int) -> bool:
        """Evening Star - bearish reversal"""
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

    def is_evening_doji_star(self, df: pd.DataFrame, idx: int) -> bool:
        """Evening Doji Star - bearish reversal"""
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

    def is_three_black_crows(self, df: pd.DataFrame, idx: int) -> bool:
        """Three Black Crows - bearish reversal"""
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

    def is_bearish_harami(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Harami - bearish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Previous bullish candle engulfs current bearish candle
        prev_bullish = prev['close'] > prev['open']
        curr_bearish = curr['close'] < curr['open']
        curr_inside = curr['high'] < prev['high'] and curr['low'] > prev['low']
        
        return prev_bullish and curr_bearish and curr_inside

    def is_bearish_harami_cross(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Harami Cross - bearish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Previous bullish candle engulfs current doji
        prev_bullish = prev['close'] > prev['open']
        curr_doji = abs(curr['close'] - curr['open']) < (curr['high'] - curr['low']) * 0.1
        curr_inside = curr['high'] < prev['high'] and curr['low'] > prev['low']
        
        return prev_bullish and curr_doji and curr_inside

    def is_three_inside_down(self, df: pd.DataFrame, idx: int) -> bool:
        """Three Inside Down - bearish reversal"""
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

    def is_three_outside_down(self, df: pd.DataFrame, idx: int) -> bool:
        """Three Outside Down - bearish reversal"""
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

    def is_tweezer_top(self, df: pd.DataFrame, idx: int) -> bool:
        """Tweezer Top - bearish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Two candles with same high, first bullish, second bearish
        same_high = abs(prev['high'] - curr['high']) / prev['high'] < 0.001
        prev_bullish = prev['close'] > prev['open']
        curr_bearish = curr['close'] < curr['open']
        
        return same_high and prev_bullish and curr_bearish

    def is_bearish_abandoned_baby(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Abandoned Baby - bearish reversal"""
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

    def is_bearish_meeting_lines(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Meeting Lines - bearish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # First: bullish candle
        # Second: bearish candle with same close price
        prev_bullish = prev['close'] > prev['open']
        curr_bearish = curr['close'] < curr['open']
        same_close = abs(prev['close'] - curr['close']) / prev['close'] < 0.001
        
        return prev_bullish and curr_bearish and same_close

    def is_bearish_tasuki_gap(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Tasuki Gap - bearish continuation"""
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

    def is_bearish_three_line_strike(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Three Line Strike - bearish reversal"""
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

    def is_bearish_stick_sandwich(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Stick Sandwich - bearish reversal"""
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

    def is_bearish_breakaway(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Breakaway - bearish reversal"""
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

    def is_bearish_kicker(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Kicker - bearish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Previous: bullish candle
        # Current: bearish candle with gap down open
        prev_bullish = prev['close'] > prev['open']
        curr_bearish = curr['close'] < curr['open']
        gap_down_open = curr['open'] < prev['open']
        
        return prev_bullish and curr_bearish and gap_down_open

    def is_bearish_tri_star_doji(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Tri-Star Doji - bearish reversal"""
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

    def is_bearish_belt_hold(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Belt Hold - bearish reversal"""
        row = df.iloc[idx]
        
        # Long bearish candle that opens at high and has small lower shadow
        bearish = row['close'] < row['open']
        opens_at_high = abs(row['high'] - row['open']) / row['open'] < 0.001
        small_lower_shadow = (row['close'] - row['low']) < 0.2 * abs(row['close'] - row['open'])
        long_body = abs(row['close'] - row['open']) > (row['high'] - row['low']) * 0.6
        
        return bearish and opens_at_high and small_lower_shadow and long_body

    def is_bearish_on_neck_line(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish On-Neck Line - bearish continuation"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # First: bearish candle
        # Second: bullish candle that closes at previous low
        prev_bearish = prev['close'] < prev['open']
        curr_bullish = curr['close'] > curr['open']
        on_neck = abs(curr['close'] - prev['low']) / prev['low'] < 0.001
        
        return prev_bearish and curr_bullish and on_neck

    def is_bearish_separating_lines(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Separating Lines - bearish continuation"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # First: bullish candle
        # Second: bearish candle with same open
        prev_bullish = prev['close'] > prev['open']
        curr_bearish = curr['close'] < curr['open']
        same_open = abs(prev['open'] - curr['open']) / prev['open'] < 0.001
        
        return prev_bullish and curr_bearish and same_open

    # ===== BULLISH PATTERNS (ONLY AT LOWER LOWS) =====
    def is_hammer(self, row: pd.Series) -> bool:
        """Hammer pattern - bullish reversal"""
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - max(row['open'], row['close'])
        lower_shadow = min(row['open'], row['close']) - row['low']
        return (lower_shadow >= 2 * body and upper_shadow <= 0.1 * body and body > 0)

    def is_inverted_hammer(self, row: pd.Series) -> bool:
        """Inverted Hammer - bullish reversal"""
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - max(row['open'], row['close'])
        lower_shadow = min(row['open'], row['close']) - row['low']
        return (upper_shadow >= 2 * body and lower_shadow <= 0.1 * body and body > 0)

    def is_bullish_engulfing(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Engulfing - bullish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        return (prev['close'] < prev['open'] and curr['close'] > curr['open'] and
                curr['open'] < prev['close'] and curr['close'] > prev['open'])

    def is_piercing_line(self, df: pd.DataFrame, idx: int) -> bool:
        """Piercing Line - bullish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        midpoint = (prev['open'] + prev['close']) / 2
        return (prev['close'] < prev['open'] and  # Previous bearish
                curr['open'] < prev['low'] and     # Gap down
                curr['close'] > midpoint and       # Close above midpoint
                curr['close'] < prev['open'] and   # Close below previous open
                curr['close'] > curr['open'])      # Current bullish

    def is_morning_star(self, df: pd.DataFrame, idx: int) -> bool:
        """Morning Star - bullish reversal"""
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

    def is_morning_doji_star(self, df: pd.DataFrame, idx: int) -> bool:
        """Morning Doji Star - bullish reversal"""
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

    def is_three_white_soldiers(self, df: pd.DataFrame, idx: int) -> bool:
        """Three White Soldiers - bullish reversal"""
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

    def is_bullish_harami(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Harami - bullish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Previous bearish candle engulfs current bullish candle
        prev_bearish = prev['close'] < prev['open']
        curr_bullish = curr['close'] > curr['open']
        curr_inside = curr['high'] < prev['high'] and curr['low'] > prev['low']
        
        return prev_bearish and curr_bullish and curr_inside

    def is_bullish_harami_cross(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Harami Cross - bullish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Previous bearish candle engulfs current doji
        prev_bearish = prev['close'] < prev['open']
        curr_doji = abs(curr['close'] - curr['open']) < (curr['high'] - curr['low']) * 0.1
        curr_inside = curr['high'] < prev['high'] and curr['low'] > prev['low']
        
        return prev_bearish and curr_doji and curr_inside

    def is_three_inside_up(self, df: pd.DataFrame, idx: int) -> bool:
        """Three Inside Up - bullish reversal"""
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

    def is_three_outside_up(self, df: pd.DataFrame, idx: int) -> bool:
        """Three Outside Up - bullish reversal"""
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

    def is_tweezer_bottom(self, df: pd.DataFrame, idx: int) -> bool:
        """Tweezer Bottom - bullish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Two candles with same low, first bearish, second bullish
        same_low = abs(prev['low'] - curr['low']) / prev['low'] < 0.001
        prev_bearish = prev['close'] < prev['open']
        curr_bullish = curr['close'] > curr['open']
        
        return same_low and prev_bearish and curr_bullish

    def is_bullish_abandoned_baby(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Abandoned Baby - bullish reversal"""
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

    def is_bullish_meeting_lines(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Meeting Lines - bullish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # First: bearish candle
        # Second: bullish candle with same close price
        prev_bearish = prev['close'] < prev['open']
        curr_bullish = curr['close'] > curr['open']
        same_close = abs(prev['close'] - curr['close']) / prev['close'] < 0.001
        
        return prev_bearish and curr_bullish and same_close

    def is_bullish_tasuki_gap(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Tasuki Gap - bullish continuation"""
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

    def is_bullish_three_line_strike(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Three Line Strike - bullish reversal"""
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

    def is_bullish_stick_sandwich(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Stick Sandwich - bullish reversal"""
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

    def is_bullish_breakaway(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Breakaway - bullish reversal"""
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

    def is_bullish_kicker(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Kicker - bullish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Previous: bearish candle
        # Current: bullish candle with gap up open
        prev_bearish = prev['close'] < prev['open']
        curr_bullish = curr['close'] > curr['open']
        gap_up_open = curr['open'] > prev['open']
        
        return prev_bearish and curr_bullish and gap_up_open

    def is_bullish_tri_star_doji(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Tri-Star Doji - bullish reversal"""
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

    def is_bullish_belt_hold(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Belt Hold - bullish reversal"""
        row = df.iloc[idx]
        
        # Long bullish candle that opens at low and has small upper shadow
        bullish = row['close'] > row['open']
        opens_at_low = abs(row['low'] - row['open']) / row['open'] < 0.001
        small_upper_shadow = (row['high'] - row['close']) < 0.2 * abs(row['close'] - row['open'])
        long_body = abs(row['close'] - row['open']) > (row['high'] - row['low']) * 0.6
        
        return bullish and opens_at_low and small_upper_shadow and long_body

    def is_bullish_hikkake(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Hikkake - bullish reversal"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # Inside bar followed by downward breakout, then upward reversal
        inside_bar = second['high'] < first['high'] and second['low'] > first['low']
        downward_breakout = third['low'] < second['low']
        upward_reversal = third['close'] > second['high']
        
        return inside_bar and downward_breakout and upward_reversal

    def is_bullish_homing_pigeon(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Homing Pigeon - bullish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Two bearish candles, second inside first
        prev_bearish = prev['close'] < prev['open']
        curr_bearish = curr['close'] < curr['open']
        curr_inside = curr['high'] < prev['high'] and curr['low'] > prev['low']
        curr_smaller = abs(curr['close'] - curr['open']) < abs(prev['close'] - prev['open'])
        
        return prev_bearish and curr_bearish and curr_inside and curr_smaller

    def is_bullish_on_neck_line(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish On-Neck Line - bullish reversal"""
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
        """Bullish Separating Lines - bullish continuation"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # First: bearish candle
        # Second: bullish candle with same open
        prev_bearish = prev['close'] < prev['open']
        curr_bullish = curr['close'] > curr['open']
        same_open = abs(prev['open'] - curr['open']) / prev['open'] < 0.001
        
        return prev_bearish and curr_bullish and same_open

    def detect_patterns_on_last_candle(self, symbol: str, timeframe: str, df: pd.DataFrame) -> List[Dict]:
        """Detect all patterns on the last closed candle with strict trend conditions"""
        patterns = []
        
        if len(df) < 21:
            return patterns
        
        # Get the last completed candle (not the current forming one)
        last_idx = len(df) - 2  # -2 because last candle might still be forming
        last_candle = df.iloc[last_idx]
        
        # Find market structure
        higher_highs = self.find_higher_highs(df)
        lower_lows = self.find_lower_lows(df)
        equal_highs = self.find_equal_highs(df)
        equal_lows = self.find_equal_lows(df)
        
        # ONLY detect bearish patterns at higher highs
        if last_idx in higher_highs:
            # Check for Equal Highs pattern (custom)
            if last_idx in equal_highs:
                patterns.append({
                    'symbol': symbol,
                    'pattern': 'Equal Highs',
                    'type': 'BEARISH',
                    'location': 'Higher High',
                    'timeframe': timeframe.upper(),
                    'timestamp': last_candle['timestamp'],
                    'price': last_candle['close']
                })
            
            # Check all bearish patterns
            bearish_patterns = [
                (self.is_shooting_star(last_candle), 'Shooting Star'),
                (self.is_hanging_man(last_candle), 'Hanging Man'),
                (self.is_bearish_engulfing(df, last_idx), 'Bearish Engulfing'),
                (self.is_dark_cloud_cover(df, last_idx), 'Dark Cloud Cover'),
                (self.is_evening_star(df, last_idx), 'Evening Star'),
                (self.is_evening_doji_star(df, last_idx), 'Evening Doji Star'),
                (self.is_three_black_crows(df, last_idx), 'Three Black Crows'),
                (self.is_bearish_harami(df, last_idx), 'Bearish Harami'),
                (self.is_bearish_harami_cross(df, last_idx), 'Bearish Harami Cross'),
                (self.is_three_inside_down(df, last_idx), 'Three Inside Down'),
                (self.is_three_outside_down(df, last_idx), 'Three Outside Down'),
                (self.is_tweezer_top(df, last_idx), 'Tweezer Top'),
                (self.is_bearish_abandoned_baby(df, last_idx), 'Bearish Abandoned Baby'),
                (self.is_bearish_meeting_lines(df, last_idx), 'Bearish Meeting Lines'),
                (self.is_bearish_tasuki_gap(df, last_idx), 'Bearish Tasuki Gap'),
                (self.is_bearish_three_line_strike(df, last_idx), 'Bearish Three Line Strike'),
                (self.is_bearish_stick_sandwich(df, last_idx), 'Bearish Stick Sandwich'),
                (self.is_bearish_breakaway(df, last_idx), 'Bearish Breakaway'),
                (self.is_bearish_kicker(df, last_idx), 'Bearish Kicker'),
                (self.is_bearish_tri_star_doji(df, last_idx), 'Bearish Tri-Star Doji'),
                (self.is_bearish_belt_hold(df, last_idx), 'Bearish Belt Hold'),
                (self.is_bearish_on_neck_line(df, last_idx), 'Bearish On-Neck Line'),
                (self.is_bearish_separating_lines(df, last_idx), 'Bearish Separating Lines')
            ]
            
            for condition, pattern_name in bearish_patterns:
                if condition:
                    patterns.append({
                        'symbol': symbol,
                        'pattern': pattern_name,
                        'type': 'BEARISH',
                        'location': 'Higher High',
                        'timeframe': timeframe.upper(),
                        'timestamp': last_candle['timestamp'],
                        'price': last_candle['close']
                    })
        
        # ONLY detect bullish patterns at lower lows
        if last_idx in lower_lows:
            # Check for Equal Lows pattern (custom)
            if last_idx in equal_lows:
                patterns.append({
                    'symbol': symbol,
                    'pattern': 'Equal Lows',
                    'type': 'BULLISH',
                    'location': 'Lower Low',
                    'timeframe': timeframe.upper(),
                    'timestamp': last_candle['timestamp'],
                    'price': last_candle['close']
                })
            
            # Check all bullish patterns
            bullish_patterns = [
                (self.is_hammer(last_candle), 'Hammer'),
                (self.is_inverted_hammer(last_candle), 'Inverted Hammer'),
                (self.is_bullish_engulfing(df, last_idx), 'Bullish Engulfing'),
                (self.is_piercing_line(df, last_idx), 'Piercing Line'),
                (self.is_morning_star(df, last_idx), 'Morning Star'),
                (self.is_morning_doji_star(df, last_idx), 'Morning Doji Star'),
                (self.is_three_white_soldiers(df, last_idx), 'Three White Soldiers'),
                (self.is_bullish_harami(df, last_idx), 'Bullish Harami'),
                (self.is_bullish_harami_cross(df, last_idx), 'Bullish Harami Cross'),
                (self.is_three_inside_up(df, last_idx), 'Three Inside Up'),
                (self.is_three_outside_up(df, last_idx), 'Three Outside Up'),
                (self.is_tweezer_bottom(df, last_idx), 'Tweezer Bottom'),
                (self.is_bullish_abandoned_baby(df, last_idx), 'Bullish Abandoned Baby'),
                (self.is_bullish_meeting_lines(df, last_idx), 'Bullish Meeting Lines'),
                (self.is_bullish_tasuki_gap(df, last_idx), 'Bullish Tasuki Gap'),
                (self.is_bullish_three_line_strike(df, last_idx), 'Bullish Three Line Strike'),
                (self.is_bullish_stick_sandwich(df, last_idx), 'Bullish Stick Sandwich'),
                (self.is_bullish_breakaway(df, last_idx), 'Bullish Breakaway'),
                (self.is_bullish_kicker(df, last_idx), 'Bullish Kicker'),
                (self.is_bullish_tri_star_doji(df, last_idx), 'Bullish Tri-Star Doji'),
                (self.is_bullish_belt_hold(df, last_idx), 'Bullish Belt Hold'),
                (self.is_bullish_hikkake(df, last_idx), 'Bullish Hikkake'),
                (self.is_bullish_homing_pigeon(df, last_idx), 'Bullish Homing Pigeon'),
                (self.is_bullish_on_neck_line(df, last_idx), 'Bullish On-Neck Line'),
                (self.is_bullish_separating_lines(df, last_idx), 'Bullish Separating Lines')
            ]
            
            for condition, pattern_name in bullish_patterns:
                if condition:
                    patterns.append({
                        'symbol': symbol,
                        'pattern': pattern_name,
                        'type': 'BULLISH',
                        'location': 'Lower Low',
                        'timeframe': timeframe.upper(),
                        'timestamp': last_candle['timestamp'],
                        'price': last_candle['close']
                    })
        
        return patterns

    def scan_symbol_all_timeframes(self, symbol: str) -> List[Dict]:
        """Scan a symbol across all timeframes"""
        all_patterns = []
        
        for tf_name, tf_info in self.timeframes.items():
            try:
                df = self.get_kline_data(symbol, tf_info['interval'])
                if df is not None and len(df) > 21:
                    patterns = self.detect_patterns_on_last_candle(symbol, tf_name, df)
                    all_patterns.extend(patterns)
            except Exception:
                continue
        
        return all_patterns

    def instant_scan_all_pairs(self, pairs: List[str]) -> List[Dict]:
        """Scan all pairs instantly using threading"""
        print(f"🚀 INSTANT SCAN: Analyzing last closed candles...")
        print(f"📊 Scanning {len(pairs)} pairs across {len(self.timeframes)} timeframes")
        print("⚡ This should complete in seconds...")
        
        all_patterns = []
        scan_start = time.time()
        
        # Use ThreadPoolExecutor for parallel processing
        with ThreadPoolExecutor(max_workers=50) as executor:
            # Submit all tasks
            future_to_symbol = {
                executor.submit(self.scan_symbol_all_timeframes, symbol): symbol 
                for symbol in pairs
            }
            
            # Collect results
            completed = 0
            for future in as_completed(future_to_symbol):
                symbol = future_to_symbol[future]
                try:
                    patterns = future.result()
                    all_patterns.extend(patterns)
                    completed += 1
                    
                    # Progress update every 50 symbols
                    if completed % 50 == 0:
                        print(f"📈 Processed {completed}/{len(pairs)} pairs...")
                        
                except Exception as e:
                    pass  # Skip failed symbols
        
        scan_duration = time.time() - scan_start
        print(f"✅ Scan completed in {scan_duration:.1f} seconds")
        
        return all_patterns

    def print_immediate_signal(self, patterns: List[Dict]):
        """Print immediate signal with exact formatting requested"""
        if not patterns:
            print("❌ No patterns detected on last closed candles")
            return
        
        print(f"\n🚨 IMMEDIATE SIGNAL – CANDLE JUST CLOSED")
        print("=" * 60)
        
        for pattern in patterns:
            # Calculate time since candle closed
            now = self.get_utc_now()
            candle_time = pattern['timestamp']
            time_diff = now - candle_time
            minutes_ago = int(time_diff.total_seconds() / 60)
            
            # Get volume data
            volume = self.get_volume_for_pattern(pattern['symbol'], pattern['timeframe'])
            
            # Format based on pattern type
            if pattern['type'] == 'BEARISH':
                print(f"🔴 {pattern['symbol']} | {pattern['pattern']} (BEARISH)")
            else:
                print(f"🟢 {pattern['symbol']} | {pattern['pattern']} (BULLISH)")
            
            print(f"📍 Location: {pattern['location']}       | ⏱️ Timeframe: {pattern['timeframe']}")
            print(f"💰 Price: ${pattern['price']:.4f}              | 📊 Volume: {volume}")
            print(f"🕐 Candle Closed: {candle_time.strftime('%Y-%m-%d %H:%M:%S')} UTC ({minutes_ago} minute{'s' if minutes_ago != 1 else ''} ago)")
            print("-" * 60)
        
        print("=" * 60)

    def get_volume_for_pattern(self, symbol: str, timeframe: str) -> int:
        """Get volume for the pattern candle"""
        try:
            tf_info = self.timeframes.get(timeframe.lower(), {'interval': '1h'})
            df = self.get_kline_data(symbol, tf_info['interval'], limit=5)
            if df is not None and len(df) > 1:
                # Get volume of last closed candle
                volume = df.iloc[-2]['volume']
                return int(volume)
        except:
            pass
        return 0

    def print_countdown_timers(self):
        """Print countdown for all timeframes"""
        print(f"\n⏳ COUNTDOWN TO NEXT CANDLE CLOSES:")
        print("-" * 50)
        
        now = self.get_utc_now()
        
        for tf_name, tf_info in self.timeframes.items():
            next_close = self.get_next_close_for_timeframe(tf_name, now)
            time_diff = next_close - now
            
            total_minutes = int(time_diff.total_seconds() / 60)
            hours = total_minutes // 60
            minutes = total_minutes % 60
            
            if hours > 0:
                time_str = f"{hours} hours {minutes} minutes"
            else:
                time_str = f"{minutes} minutes"
            
            print(f"⏳ Waiting for next {tf_name.upper()} candle... (Closes in {time_str})")
        
        print("-" * 50)

    def get_next_close_for_timeframe(self, timeframe: str, now: datetime) -> datetime:
        """Get next candle close time for specific timeframe"""
        tf_info = self.timeframes[timeframe]
        minutes = tf_info['minutes']
        
        if timeframe == '1d':
            # Daily candles close at midnight UTC
            next_close = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        else:
            # For hourly timeframes
            interval_hours = minutes // 60
            current_hour = now.hour
            hours_since_start = current_hour % interval_hours
            next_close_hour = current_hour + (interval_hours - hours_since_start)
            
            if next_close_hour >= 24:
                next_close = (now + timedelta(days=1)).replace(hour=next_close_hour - 24, minute=0, second=0, microsecond=0)
            else:
                next_close = now.replace(hour=next_close_hour, minute=0, second=0, microsecond=0)
        
        return next_close

    def clear_screen(self):
        """Clear the screen for fresh output"""
        import os
        os.system('cls' if os.name == 'nt' else 'clear')

    def start_monitoring_with_cycle(self, pairs: List[str]):
        """Start monitoring with clear cycle: detect → countdown → clear → repeat"""
        print(f"\n🔁 STARTING MONITORING CYCLE...")
        print("📋 Pattern: Detect → Countdown → Clear → Repeat")
        
        while True:
            try:
                # Find the next candle close across all timeframes
                next_close_time, next_timeframe = self.get_next_candle_close_time()
                now = self.get_utc_now()
                wait_seconds = (next_close_time - now).total_seconds()
                
                # Show countdown while waiting
                while wait_seconds > 30:
                    now = self.get_utc_now()
                    wait_seconds = (next_close_time - now).total_seconds()
                    wait_minutes = int(wait_seconds / 60)
                    
                    print(f"\r⏳ Next {next_timeframe.upper()} candle closes in: {wait_minutes} minutes", end="", flush=True)
                    time.sleep(30)  # Update every 30 seconds
                
                # Final countdown
                print(f"\n🚨 {next_timeframe.upper()} candle closing in {int(wait_seconds)} seconds...")
                time.sleep(max(0, wait_seconds) + 5)  # Wait + buffer
                
                # Clear screen for fresh output
                self.clear_screen()
                
                # Immediate detection after candle close
                print("🔍 SCANNING NEW CLOSED CANDLE...")
                patterns = self.instant_scan_all_pairs(pairs)
                
                # Show immediate signals
                self.print_immediate_signal(patterns)
                
                # Show countdown timers
                self.print_countdown_timers()
                
            except KeyboardInterrupt:
                print("\n⏹️ Monitoring stopped.")
                break
            except Exception as e:
                print(f"❌ Error: {e}")
                time.sleep(60)

def main():
    detector = StrictPatternDetector()
    
    print("🚀 STRICT PATTERN DETECTOR")
    print("📊 Timeframes: 1H, 2H, 3H, 4H, 6H, 12H, 1D")
    print("🔻 Bearish patterns ONLY at Higher Highs")
    print("🔼 Bullish patterns ONLY at Lower Lows")
    print("=" * 80)
    
    # Get top 500 USDT pairs
    pairs = detector.get_top_500_usdt_pairs()
    
    # IMMEDIATE DETECTION on script start
    print("🚨 IMMEDIATE PATTERN DETECTION...")
    patterns = detector.instant_scan_all_pairs(pairs)
    detector.print_immediate_signal(patterns)
    
    # Show countdown timers
    detector.print_countdown_timers()
    
    # Start monitoring cycle
    detector.start_monitoring_with_cycle(pairs)

if __name__ == "__main__":
    main()
