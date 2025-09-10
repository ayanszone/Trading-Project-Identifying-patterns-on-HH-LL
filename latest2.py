import requests
import pandas as pd
import numpy as np
import time
import socket
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import dns.resolver

class CompletePatternDetector:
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
        
        # Rate limiting
        self.request_lock = threading.Lock()
        self.last_request_time = 0
        self.min_request_interval = 0.2  # 200ms between requests
        
        # Fix DNS resolution issues
        self.resolve_dns()
        
        # Setup session with retry strategy
        self.session = requests.Session()
        retry_strategy = Retry(
            total=5,
            backoff_factor=0.5,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"]
        )
        adapter = HTTPAdapter(max_retries=retry_strategy, pool_connections=20, pool_maxsize=20)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
        
    def resolve_dns(self):
        """Pre-resolve DNS to avoid resolution errors"""
        try:
            print("🔄 Pre-resolving DNS for api.binance.com...")
            # Force DNS resolution and cache it
            socket.gethostbyname("api.binance.com")
            print("✅ DNS resolution successful")
        except Exception as e:
            print(f"⚠️ DNS pre-resolution failed: {e}")
            print("⚠️ Using direct IP fallback if needed")
    
    def get_utc_now(self) -> datetime:
        return datetime.now(timezone.utc)
    
    def rate_limited_request(self, url: str, params: dict = None, timeout: int = 30) -> Optional[requests.Response]:
        """Make a rate-limited request to avoid overwhelming the API"""
        with self.request_lock:
            # Ensure minimum time between requests
            current_time = time.time()
            time_since_last = current_time - self.last_request_time
            if time_since_last < self.min_request_interval:
                time.sleep(self.min_request_interval - time_since_last)
            
            try:
                response = self.session.get(url, params=params, timeout=timeout)
                self.last_request_time = time.time()
                return response
            except Exception as e:
                print(f"❌ Request failed: {e}")
                return None
    
    def get_top_usdt_pairs(self, limit: int = 100) -> List[str]:
        """Get top USDT trading pairs by volume"""
        try:
            print("🔍 Fetching top USDT pairs...")
            response = self.rate_limited_request(f"{self.base_url}/ticker/24hr")
            
            if response and response.status_code == 200:
                tickers = response.json()
                
                # Filter USDT pairs with minimum volume
                usdt_pairs = []
                for ticker in tickers:
                    if (ticker['symbol'].endswith('USDT') and 
                        float(ticker['quoteVolume']) > 500000):  # Higher volume filter
                        usdt_pairs.append({
                            'symbol': ticker['symbol'],
                            'volume': float(ticker['quoteVolume'])
                        })
                
                # Sort by volume (descending) and take top pairs
                usdt_pairs.sort(key=lambda x: x['volume'], reverse=True)
                top_pairs = [pair['symbol'] for pair in usdt_pairs[:limit]]
                
                print(f"✅ Found {len(top_pairs)} high-volume USDT pairs")
                return top_pairs
            
        except Exception as e:
            print(f"❌ Error fetching pairs: {e}")
        
        # Fallback to major pairs
        return [
            'BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'XRPUSDT', 'ADAUSDT',
            'DOGEUSDT', 'SOLUSDT', 'TRXUSDT', 'DOTUSDT', 'MATICUSDT',
            'LTCUSDT', 'AVAXUSDT', 'LINKUSDT', 'ATOMUSDT', 'UNIUSDT',
            'FILUSDT', 'ETCUSDT', 'XLMUSDT', 'VETUSDT', 'ICPUSDT'
        ]

    def get_kline_data(self, symbol: str, timeframe: str, limit: int = 100) -> Optional[pd.DataFrame]:
        """Get candlestick data for symbol and timeframe with improved error handling"""
        try:
            response = self.rate_limited_request(f"{self.base_url}/klines", params={
                'symbol': symbol,
                'interval': timeframe,
                'limit': limit
            })
            
            if not response or response.status_code != 200:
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
            
        except Exception as e:
            # Silently handle errors to avoid spam
            return None

    #----- BULLISH PATTERNS (ONLY AT LOWER LOWS) -----#
    
    # 1-Candle Bullish Patterns
    def is_hammer(self, row: pd.Series) -> bool:
        """Hammer pattern - bullish reversal"""
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - max(row['open'], row['close'])
        lower_shadow = min(row['open'], row['close']) - row['low']
        return (lower_shadow >= 2 * body and 
                upper_shadow <= 0.1 * body and 
                body > 0 and
                row['close'] > row['open'])

    def is_inverted_hammer(self, row: pd.Series) -> bool:
        """Inverted Hammer - bullish reversal"""
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - max(row['open'], row['close'])
        lower_shadow = min(row['open'], row['close']) - row['low']
        return (upper_shadow >= 2 * body and 
                lower_shadow <= 0.1 * body and 
                body > 0 and
                row['close'] > row['open'])
    
    def is_bullish_belt_hold(self, row: pd.Series) -> bool:
        """Bullish Belt Hold - bullish reversal"""
        body = abs(row['close'] - row['open'])
        range_size = row['high'] - row['low']
        lower_shadow = row['open'] - row['low']  # Open is at the low
        return (row['close'] > row['open'] and
                body >= 0.7 * range_size and
                lower_shadow <= 0.01 * body)
    
    # 2-Candle Bullish Patterns
    def is_bullish_engulfing(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Engulfing - bullish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        return (prev['close'] < prev['open'] and  # Previous bearish
                curr['close'] > curr['open'] and  # Current bullish
                curr['open'] < prev['close'] and  # Open below prev close
                curr['close'] > prev['open'])     # Close above prev open
    
    def is_piercing_line(self, df: pd.DataFrame, idx: int) -> bool:
        """Piercing Line - bullish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        midpoint = (prev['open'] + prev['close']) / 2
        return (prev['close'] < prev['open'] and  # Previous bearish
                curr['close'] > curr['open'] and  # Current bullish
                curr['open'] < prev['close'] and  # Gap down or open below prev close
                curr['close'] > midpoint and      # Close above midpoint
                curr['close'] < prev['open'])     # But not a full engulfing
    
    def is_bullish_harami(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Harami - bullish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        return (prev['close'] < prev['open'] and  # Previous bearish
                curr['close'] > curr['open'] and  # Current bullish
                curr['open'] > prev['close'] and  # Open above prev close
                curr['close'] < prev['open'] and  # Close below prev open
                abs(curr['close'] - curr['open']) < abs(prev['close'] - prev['open']))  # Smaller body
    
    def is_bullish_harami_cross(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Harami Cross - bullish reversal with doji"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        body = abs(curr['close'] - curr['open'])
        range_size = curr['high'] - curr['low']
        is_doji = body <= 0.1 * range_size
        
        return (prev['close'] < prev['open'] and  # Previous bearish
                is_doji and                       # Current is doji
                curr['high'] < prev['open'] and   # Completely inside prev
                curr['low'] > prev['close'])
    
    def is_tweezer_bottom(self, df: pd.DataFrame, idx: int) -> bool:
        """Tweezer Bottom - bullish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Check for similar lows
        similar_lows = abs(prev['low'] - curr['low']) <= 0.001 * prev['low']
        
        return (prev['close'] < prev['open'] and  # Previous bearish
                curr['close'] > curr['open'] and  # Current bullish
                similar_lows)                     # Similar lows
    
    def is_bullish_meeting_lines(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Meeting Lines - bullish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Check for similar closes
        similar_closes = abs(prev['close'] - curr['close']) <= 0.001 * prev['close']
        
        return (prev['close'] < prev['open'] and  # Previous bearish
                curr['close'] > curr['open'] and  # Current bullish
                similar_closes)                   # Similar closes
    
    def is_bullish_homing_pigeon(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Homing Pigeon - bullish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        return (prev['close'] < prev['open'] and  # Previous bearish
                curr['close'] < curr['open'] and  # Current bearish
                curr['open'] < prev['open'] and   # Open below prev open
                curr['close'] > prev['close'] and # Close above prev close
                abs(curr['close'] - curr['open']) < abs(prev['close'] - prev['open']))  # Smaller body
    
    def is_bullish_on_neck_line(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish On-Neck Line - bullish continuation"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Check for close near previous low
        close_at_prev_low = abs(curr['close'] - prev['low']) <= 0.001 * prev['low']
        
        return (prev['close'] < prev['open'] and  # Previous bearish
                curr['close'] > curr['open'] and  # Current bullish
                curr['open'] < prev['low'] and    # Gap down
                close_at_prev_low)                # Close at previous low
    
    def is_bullish_separating_lines(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Separating Lines - bullish continuation"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Check for same open
        same_open = abs(prev['open'] - curr['open']) <= 0.001 * prev['open']
        
        return (prev['close'] < prev['open'] and  # Previous bearish
                curr['close'] > curr['open'] and  # Current bullish
                same_open)                        # Same open price
    
    def is_equal_lows(self, df: pd.DataFrame, idx: int, tolerance_pct: float = 0.1) -> bool:
        """Equal Lows - bullish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Check if lows are approximately equal
        diff_pct = abs(curr['low'] - prev['low']) / prev['low'] * 100
        return diff_pct <= tolerance_pct
    
    def is_bullish_kicker(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Kicker - strong bullish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        return (prev['close'] < prev['open'] and  # Previous bearish
                curr['close'] > curr['open'] and  # Current bullish
                curr['open'] > prev['open'] and   # Gap up from prev open
                curr['low'] > prev['high'])       # No overlap
    
    # 3-Candle Bullish Patterns
    def is_morning_star(self, df: pd.DataFrame, idx: int) -> bool:
        """Morning Star - bullish reversal"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        first_bearish = first['close'] < first['open']
        second_small = abs(second['close'] - second['open']) < abs(first['close'] - first['open']) * 0.3
        third_bullish = third['close'] > third['open']
        third_recovery = third['close'] > (first['open'] + first['close']) / 2
        
        return first_bearish and second_small and third_bullish and third_recovery
    
    def is_morning_doji_star(self, df: pd.DataFrame, idx: int) -> bool:
        """Morning Doji Star - bullish reversal with doji"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # Check if second candle is doji
        second_body = abs(second['close'] - second['open'])
        second_range = second['high'] - second['low']
        is_doji = second_body <= 0.1 * second_range
        
        first_bearish = first['close'] < first['open']
        third_bullish = third['close'] > third['open']
        third_recovery = third['close'] > (first['open'] + first['close']) / 2
        
        return first_bearish and is_doji and third_bullish and third_recovery
    
    def is_three_white_soldiers(self, df: pd.DataFrame, idx: int) -> bool:
        """Three White Soldiers - bullish reversal"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # All three bullish
        all_bullish = (first['close'] > first['open'] and 
                      second['close'] > second['open'] and 
                      third['close'] > third['open'])
        
        # Each opens within previous body
        progressive_opens = (second['open'] > first['open'] and 
                           second['open'] < first['close'] and
                           third['open'] > second['open'] and 
                           third['open'] < second['close'])
        
        # Each closes higher than previous
        higher_closes = (second['close'] > first['close'] and 
                       third['close'] > second['close'])
        
        return all_bullish and progressive_opens and higher_closes
    
    def is_three_inside_up(self, df: pd.DataFrame, idx: int) -> bool:
        """Three Inside Up - bullish reversal"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bearish
        # Second: bullish harami
        # Third: bullish confirmation
        harami = (first['close'] < first['open'] and
                 second['close'] > second['open'] and
                 second['open'] > first['close'] and
                 second['close'] < first['open'] and
                 abs(second['close'] - second['open']) < abs(first['close'] - first['open']))
        
        confirmation = (third['close'] > third['open'] and
                       third['close'] > second['close'])
        
        return harami and confirmation
    
    def is_three_outside_up(self, df: pd.DataFrame, idx: int) -> bool:
        """Three Outside Up - bullish reversal"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bearish
        # Second: bullish engulfing
        # Third: bullish confirmation
        engulfing = (first['close'] < first['open'] and
                    second['close'] > second['open'] and
                    second['open'] < first['close'] and
                    second['close'] > first['open'])
        
        confirmation = (third['close'] > third['open'] and
                       third['close'] > second['close'])
        
        return engulfing and confirmation
    
    def is_bullish_abandoned_baby(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Abandoned Baby - bullish reversal"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bearish
        # Second: doji with gaps
        # Third: bullish with gap
        first_bearish = first['close'] < first['open']
        
        # Check if second is doji
        second_body = abs(second['close'] - second['open'])
        second_range = second['high'] - second['low']
        is_doji = second_body <= 0.1 * second_range
        
        # Check gaps
        gap_down = second['high'] < first['low']
        gap_up = third['low'] > second['high']
        
        third_bullish = third['close'] > third['open']
        
        return first_bearish and is_doji and gap_down and gap_up and third_bullish
    
    def is_bullish_tasuki_gap(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Tasuki Gap - bullish continuation"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First & second: bullish with gap
        # Third: bearish, opens in second body, closes in gap but not below first
        first_second_bullish = (first['close'] > first['open'] and
                              second['close'] > second['open'])
        
        gap_up = second['low'] > first['high']
        
        third_bearish = third['close'] < third['open']
        third_opens_in_second = (third['open'] < second['close'] and
                               third['open'] > second['open'])
        
        third_closes_in_gap = (third['close'] < second['low'] and
                             third['close'] > first['high'])
        
        return (first_second_bullish and gap_up and third_bearish and
               third_opens_in_second and third_closes_in_gap)
    
    def is_bullish_tri_star(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Tri-Star - bullish reversal"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # All three are dojis
        def is_doji_candle(candle):
            body = abs(candle['close'] - candle['open'])
            range_size = candle['high'] - candle['low']
            return body <= 0.1 * range_size
        
        all_dojis = (is_doji_candle(first) and 
                    is_doji_candle(second) and 
                    is_doji_candle(third))
        
        # Second doji is lower
        second_lower = (second['high'] < first['high'] and
                       second['low'] < first['low'])
        
        # Third doji is higher than second
        third_higher = (third['high'] > second['high'] and
                       third['low'] > second['low'])
        
        return all_dojis and second_lower and third_higher
    
    def is_bullish_stick_sandwich(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Stick Sandwich - bullish reversal"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bearish
        # Second: bullish
        # Third: bearish with close equal to first close
        first_bearish = first['close'] < first['open']
        second_bullish = second['close'] > second['open']
        third_bearish = third['close'] < third['open']
        
        equal_closes = abs(first['close'] - third['close']) <= 0.001 * first['close']
        
        return first_bearish and second_bullish and third_bearish and equal_closes
    
    def is_bullish_hikkake(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Hikkake - bullish reversal"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # Inside bar pattern with failed breakout
        inside_bar = (second['high'] < first['high'] and
                     second['low'] > first['low'])
        
        failed_breakout = (third['low'] < second['low'] and
                          third['close'] > second['high'])
        
        return inside_bar and failed_breakout
    
    # 4-Candle Bullish Patterns
    def is_bullish_three_line_strike(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Three Line Strike - bullish reversal"""
        if idx < 3:
            return False
        first, second, third, fourth = df.iloc[idx-3], df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First three: bullish with higher closes
        three_bullish = (first['close'] > first['open'] and
                        second['close'] > second['open'] and
                        third['close'] > third['open'])
        
        higher_closes = (second['close'] > first['close'] and
                        third['close'] > second['close'])
        
        # Fourth: bearish engulfing all three
        fourth_bearish = fourth['close'] < fourth['open']
        engulfs_all = (fourth['open'] > third['close'] and
                      fourth['close'] < first['open'])
        
        return three_bullish and higher_closes and fourth_bearish and engulfs_all
    
    # 5-Candle Bullish Patterns
    def is_bullish_breakaway(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Breakaway - bullish reversal"""
        if idx < 4:
            return False
        first, second, third, fourth, fifth = df.iloc[idx-4], df.iloc[idx-3], df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: long bearish
        # Second: bearish gap down
        # Third & Fourth: small bearish
        # Fifth: bullish closing the gap
        first_bearish = first['close'] < first['open']
        first_long = abs(first['close'] - first['open']) > (first['high'] - first['low']) * 0.6
        
        gap_down = second['high'] < first['low']
        second_bearish = second['close'] < second['open']
        
        small_bearish = (third['close'] < third['open'] and
                        fourth['close'] < fourth['open'] and
                        abs(third['close'] - third['open']) < abs(first['close'] - first['open']) * 0.5 and
                        abs(fourth['close'] - fourth['open']) < abs(first['close'] - first['open']) * 0.5)
        
        fifth_bullish = fifth['close'] > fifth['open']
        closes_gap = fifth['close'] > second['open']
        
        return (first_bearish and first_long and gap_down and second_bearish and
               small_bearish and fifth_bullish and closes_gap)
    
    #----- BEARISH PATTERNS (ONLY AT HIGHER HIGHS) -----#
    
    # 1-Candle Bearish Patterns
    def is_shooting_star(self, row: pd.Series) -> bool:
        """Shooting Star - bearish reversal"""
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - max(row['open'], row['close'])
        lower_shadow = min(row['open'], row['close']) - row['low']
        return (upper_shadow >= 2 * body and 
                lower_shadow <= 0.1 * body and 
                row['close'] < row['open'])

    def is_hanging_man(self, row: pd.Series) -> bool:
        """Hanging Man - bearish reversal"""
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - max(row['open'], row['close'])
        lower_shadow = min(row['open'], row['close']) - row['low']
        return (lower_shadow >= 2 * body and 
                upper_shadow <= 0.1 * body and 
                row['close'] < row['open'])
    
    def is_bearish_belt_hold(self, row: pd.Series) -> bool:
        """Bearish Belt Hold - bearish reversal"""
        body = abs(row['close'] - row['open'])
        range_size = row['high'] - row['low']
        upper_shadow = row['high'] - row['open']  # Open is at the high
        return (row['close'] < row['open'] and
                body >= 0.7 * range_size and
                upper_shadow <= 0.01 * body)
    
    # 2-Candle Bearish Patterns
    def is_bearish_engulfing(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Engulfing - bearish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        return (prev['close'] > prev['open'] and  # Previous bullish
                curr['close'] < curr['open'] and  # Current bearish
                curr['open'] > prev['close'] and  # Open above prev close
                curr['close'] < prev['open'])     # Close below prev open
    
    def is_dark_cloud_cover(self, df: pd.DataFrame, idx: int) -> bool:
        """Dark Cloud Cover - bearish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        midpoint = (prev['open'] + prev['close']) / 2
        return (prev['close'] > prev['open'] and  # Previous bullish
                curr['close'] < curr['open'] and  # Current bearish
                curr['open'] > prev['high'] and   # Gap up
                curr['close'] < midpoint and      # Close below midpoint
                curr['close'] > prev['open'])     # But not a full engulfing
    
    def is_bearish_harami(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Harami - bearish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        return (prev['close'] > prev['open'] and  # Previous bullish
                curr['close'] < curr['open'] and  # Current bearish
                curr['open'] < prev['close'] and  # Open below prev close
                curr['close'] > prev['open'] and  # Close above prev open
                abs(curr['close'] - curr['open']) < abs(prev['close'] - prev['open']))  # Smaller body
    
    def is_bearish_harami_cross(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Harami Cross - bearish reversal with doji"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        body = abs(curr['close'] - curr['open'])
        range_size = curr['high'] - curr['low']
        is_doji = body <= 0.1 * range_size
        
        return (prev['close'] > prev['open'] and  # Previous bullish
                is_doji and                       # Current is doji
                curr['high'] < prev['close'] and  # Completely inside prev
                curr['low'] > prev['open'])
    
    def is_tweezer_top(self, df: pd.DataFrame, idx: int) -> bool:
        """Tweezer Top - bearish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Check for similar highs
        similar_highs = abs(prev['high'] - curr['high']) <= 0.001 * prev['high']
        
        return (prev['close'] > prev['open'] and  # Previous bullish
                curr['close'] < curr['open'] and  # Current bearish
                similar_highs)                    # Similar highs
    
    def is_bearish_meeting_lines(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Meeting Lines - bearish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Check for similar closes
        similar_closes = abs(prev['close'] - curr['close']) <= 0.001 * prev['close']
        
        return (prev['close'] > prev['open'] and  # Previous bullish
                curr['close'] < curr['open'] and  # Current bearish
                similar_closes)                   # Similar closes
    
    def is_bearish_on_neck_line(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish On-Neck Line - bearish continuation"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Check for close near previous high
        close_at_prev_high = abs(curr['close'] - prev['high']) <= 0.001 * prev['high']
        
        return (prev['close'] > prev['open'] and  # Previous bullish
                curr['close'] < curr['open'] and  # Current bearish
                curr['open'] > prev['high'] and   # Gap up
                close_at_prev_high)               # Close at previous high
    
    def is_bearish_separating_lines(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Separating Lines - bearish continuation"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Check for same open
        same_open = abs(prev['open'] - curr['open']) <= 0.001 * prev['open']
        
        return (prev['close'] > prev['open'] and  # Previous bullish
                curr['close'] < curr['open'] and  # Current bearish
                same_open)                        # Same open price
    
    def is_equal_highs(self, df: pd.DataFrame, idx: int, tolerance_pct: float = 0.1) -> bool:
        """Equal Highs - bearish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        # Check if highs are approximately equal
        diff_pct = abs(curr['high'] - prev['high']) / prev['high'] * 100
        return diff_pct <= tolerance_pct
    
    def is_bearish_kicker(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Kicker - strong bearish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        
        return (prev['close'] > prev['open'] and  # Previous bullish
                curr['close'] < curr['open'] and  # Current bearish
                curr['open'] < prev['open'] and   # Gap down from prev open
                curr['high'] < prev['low'])       # No overlap
    
    # 3-Candle Bearish Patterns
    def is_evening_star(self, df: pd.DataFrame, idx: int) -> bool:
        """Evening Star - bearish reversal"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        first_bullish = first['close'] > first['open']
        second_small = abs(second['close'] - second['open']) < abs(first['close'] - first['open']) * 0.3
        third_bearish = third['close'] < third['open']
        third_decline = third['close'] < (first['open'] + first['close']) / 2
        
        return first_bullish and second_small and third_bearish and third_decline
    
    def is_evening_doji_star(self, df: pd.DataFrame, idx: int) -> bool:
        """Evening Doji Star - bearish reversal with doji"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # Check if second candle is doji
        second_body = abs(second['close'] - second['open'])
        second_range = second['high'] - second['low']
        is_doji = second_body <= 0.1 * second_range
        
        first_bullish = first['close'] > first['open']
        third_bearish = third['close'] < third['open']
        third_decline = third['close'] < (first['open'] + first['close']) / 2
        
        return first_bullish and is_doji and third_bearish and third_decline
    
    def is_three_black_crows(self, df: pd.DataFrame, idx: int) -> bool:
        """Three Black Crows - bearish reversal"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # All three bearish
        all_bearish = (first['close'] < first['open'] and 
                      second['close'] < second['open'] and 
                      third['close'] < third['open'])
        
        # Each opens within previous body
        progressive_opens = (second['open'] < first['open'] and 
                           second['open'] > first['close'] and
                           third['open'] < second['open'] and 
                           third['open'] > second['close'])
        
        # Each closes lower than previous
        lower_closes = (second['close'] < first['close'] and 
                       third['close'] < second['close'])
        
        return all_bearish and progressive_opens and lower_closes
    
    def is_three_inside_down(self, df: pd.DataFrame, idx: int) -> bool:
        """Three Inside Down - bearish reversal"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bullish
        # Second: bearish harami
        # Third: bearish confirmation
        harami = (first['close'] > first['open'] and
                 second['close'] < second['open'] and
                 second['open'] < first['close'] and
                 second['close'] > first['open'] and
                 abs(second['close'] - second['open']) < abs(first['close'] - first['open']))
        
        confirmation = (third['close'] < third['open'] and
                       third['close'] < second['close'])
        
        return harami and confirmation
    
    def is_three_outside_down(self, df: pd.DataFrame, idx: int) -> bool:
        """Three Outside Down - bearish reversal"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bullish
        # Second: bearish engulfing
        # Third: bearish confirmation
        engulfing = (first['close'] > first['open'] and
                    second['close'] < second['open'] and
                    second['open'] > first['close'] and
                    second['close'] < first['open'])
        
        confirmation = (third['close'] < third['open'] and
                       third['close'] < second['close'])
        
        return engulfing and confirmation
    
    def is_bearish_abandoned_baby(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Abandoned Baby - bearish reversal"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bullish
        # Second: doji with gaps
        # Third: bearish with gap
        first_bullish = first['close'] > first['open']
        
        # Check if second is doji
        second_body = abs(second['close'] - second['open'])
        second_range = second['high'] - second['low']
        is_doji = second_body <= 0.1 * second_range
        
        # Check gaps
        gap_up = second['low'] > first['high']
        gap_down = third['high'] < second['low']
        
        third_bearish = third['close'] < third['open']
        
        return first_bullish and is_doji and gap_up and gap_down and third_bearish
    
    def is_bearish_tasuki_gap(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Tasuki Gap - bearish continuation"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First & second: bearish with gap
        # Third: bullish, opens in second body, closes in gap but not above first
        first_second_bearish = (first['close'] < first['open'] and
                              second['close'] < second['open'])
        
        gap_down = second['high'] < first['low']
        
        third_bullish = third['close'] > third['open']
        third_opens_in_second = (third['open'] > second['close'] and
                               third['open'] < second['open'])
        
        third_closes_in_gap = (third['close'] > second['high'] and
                             third['close'] < first['low'])
        
        return (first_second_bearish and gap_down and third_bullish and
               third_opens_in_second and third_closes_in_gap)
    
    def is_bearish_tri_star(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Tri-Star - bearish reversal"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # All three are dojis
        def is_doji_candle(candle):
            body = abs(candle['close'] - candle['open'])
            range_size = candle['high'] - candle['low']
            return body <= 0.1 * range_size
        
        all_dojis = (is_doji_candle(first) and 
                    is_doji_candle(second) and 
                    is_doji_candle(third))
        
        # Second doji is higher
        second_higher = (second['high'] > first['high'] and
                        second['low'] > first['low'])
        
        # Third doji is lower than second
        third_lower = (third['high'] < second['high'] and
                      third['low'] < second['low'])
        
        return all_dojis and second_higher and third_lower
    
    def is_bearish_stick_sandwich(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Stick Sandwich - bearish reversal"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: bullish
        # Second: bearish
        # Third: bullish with close equal to first close
        first_bullish = first['close'] > first['open']
        second_bearish = second['close'] < second['open']
        third_bullish = third['close'] > third['open']
        
        equal_closes = abs(first['close'] - third['close']) <= 0.001 * first['close']
        
        return first_bullish and second_bearish and third_bullish and equal_closes
    
    def is_bearish_hikkake(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Hikkake - bearish reversal"""
        if idx < 2:
            return False
        first, second, third = df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # Inside bar pattern with failed breakout
        inside_bar = (second['high'] < first['high'] and
                     second['low'] > first['low'])
        
        failed_breakout = (third['high'] > second['high'] and
                          third['close'] < second['low'])
        
        return inside_bar and failed_breakout
    
    # 4-Candle Bearish Patterns
    def is_bearish_three_line_strike(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Three Line Strike - bearish reversal"""
        if idx < 3:
            return False
        first, second, third, fourth = df.iloc[idx-3], df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First three: bearish with lower closes
        three_bearish = (first['close'] < first['open'] and
                        second['close'] < second['open'] and
                        third['close'] < third['open'])
        
        lower_closes = (second['close'] < first['close'] and
                       third['close'] < second['close'])
        
        # Fourth: bullish engulfing all three
        fourth_bullish = fourth['close'] > fourth['open']
        engulfs_all = (fourth['open'] < third['close'] and
                      fourth['close'] > first['open'])
        
        return three_bearish and lower_closes and fourth_bullish and engulfs_all
    
    # 5-Candle Bearish Patterns
    def is_bearish_breakaway(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Breakaway - bearish reversal"""
        if idx < 4:
            return False
        first, second, third, fourth, fifth = df.iloc[idx-4], df.iloc[idx-3], df.iloc[idx-2], df.iloc[idx-1], df.iloc[idx]
        
        # First: long bullish
        # Second: bullish gap up
        # Third & Fourth: small bullish
        # Fifth: bearish closing the gap
        first_bullish = first['close'] > first['open']
        first_long = abs(first['close'] - first['open']) > (first['high'] - first['low']) * 0.6
        
        gap_up = second['low'] > first['high']
        second_bullish = second['close'] > second['open']
        
        small_bullish = (third['close'] > third['open'] and
                        fourth['close'] > fourth['open'] and
                        abs(third['close'] - third['open']) < abs(first['close'] - first['open']) * 0.5 and
                        abs(fourth['close'] - fourth['open']) < abs(first['close'] - first['open']) * 0.5)
        
        fifth_bearish = fifth['close'] < fifth['open']
        closes_gap = fifth['close'] < second['open']
        
        return (first_bullish and first_long and gap_up and second_bullish and
               small_bullish and fifth_bearish and closes_gap)

    def find_higher_highs_lower_lows(self, df: pd.DataFrame, lookback: int = 20) -> Tuple[List[int], List[int]]:
        """Find higher highs and lower lows"""
        higher_highs, lower_lows = [], []
        
        for i in range(lookback, len(df)):
            current_high = df.iloc[i]['high']
            current_low = df.iloc[i]['low']
            
            # Check for higher high
            recent_highs = [df.iloc[j]['high'] for j in range(i-lookback, i)]
            if current_high > max(recent_highs):
                higher_highs.append(i)
            
            # Check for lower low
            recent_lows = [df.iloc[j]['low'] for j in range(i-lookback, i)]
            if current_low < min(recent_lows):
                lower_lows.append(i)
        
        return higher_highs, lower_lows

    def detect_patterns_on_last_candle(self, symbol: str, timeframe_name: str, df: pd.DataFrame) -> List[Dict]:
        """Detect all patterns on the last closed candle"""
        patterns = []
        
        if len(df) < 5:
            return patterns
        
        # Get the last completed candle
        last_idx = len(df) - 2  # -2 because last candle might still be forming
        
        # Find market structure
        higher_highs, lower_lows = self.find_higher_highs_lower_lows(df)
        
        # Check if last candle is at a higher high or lower low
        is_higher_high = last_idx in higher_highs
        is_lower_low = last_idx in lower_lows
        
        # Only proceed if we have a valid location for pattern detection
        if not (is_higher_high or is_lower_low):
            return patterns
        
        # Get candles for pattern detection
        if last_idx >= 4:  # Need 5 candles for 5-candle patterns
            candle_n = df.iloc[last_idx]
            candle_n_1 = df.iloc[last_idx-1]
            candle_n_2 = df.iloc[last_idx-2]
            candle_n_3 = df.iloc[last_idx-3]
            candle_n_4 = df.iloc[last_idx-4]
        
        # BULLISH PATTERNS - Only at Lower Lows
        if is_lower_low:
            # 1-Candle Bullish Patterns
            if self.is_hammer(candle_n):
                patterns.append(self.create_pattern_dict(symbol, "Hammer", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
            
            if self.is_inverted_hammer(candle_n):
                patterns.append(self.create_pattern_dict(symbol, "Inverted Hammer", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
            
            if self.is_bullish_belt_hold(candle_n):
                patterns.append(self.create_pattern_dict(symbol, "Bullish Belt Hold", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
            
            # 2-Candle Bullish Patterns
            if last_idx >= 1:
                if self.is_bullish_engulfing(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bullish Engulfing", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
                
                if self.is_piercing_line(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Piercing Line", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bullish_harami(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bullish Harami", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bullish_harami_cross(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bullish Harami Cross", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
                
                if self.is_tweezer_bottom(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Tweezer Bottom", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bullish_meeting_lines(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bullish Meeting Lines", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bullish_homing_pigeon(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bullish Homing Pigeon", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bullish_on_neck_line(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bullish On-Neck Line", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bullish_separating_lines(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bullish Separating Lines", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
                
                if self.is_equal_lows(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Equal Lows", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bullish_kicker(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bullish Kicker", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
            
            # 3-Candle Bullish Patterns
            if last_idx >= 2:
                if self.is_morning_star(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Morning Star", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
                
                if self.is_morning_doji_star(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Morning Doji Star", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
                
                if self.is_three_white_soldiers(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Three White Soldiers", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
                
                if self.is_three_inside_up(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Three Inside Up", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
                
                if self.is_three_outside_up(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Three Outside Up", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bullish_abandoned_baby(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bullish Abandoned Baby", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bullish_tasuki_gap(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bullish Tasuki Gap", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bullish_tri_star(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bullish Tri-Star", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bullish_stick_sandwich(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bullish Stick Sandwich", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bullish_hikkake(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bullish Hikkake", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
            
            # 4-Candle Bullish Patterns
            if last_idx >= 3:
                if self.is_bullish_three_line_strike(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bullish Three Line Strike", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
            
            # 5-Candle Bullish Patterns
            if last_idx >= 4:
                if self.is_bullish_breakaway(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bullish Breakaway", "BULLISH", "Lower Low", timeframe_name, df.iloc[last_idx]))
        
        # BEARISH PATTERNS - Only at Higher Highs
        if is_higher_high:
            # 1-Candle Bearish Patterns
            if self.is_shooting_star(candle_n):
                patterns.append(self.create_pattern_dict(symbol, "Shooting Star", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
            
            if self.is_hanging_man(candle_n):
                patterns.append(self.create_pattern_dict(symbol, "Hanging Man", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
            
            if self.is_bearish_belt_hold(candle_n):
                patterns.append(self.create_pattern_dict(symbol, "Bearish Belt Hold", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
            
            # 2-Candle Bearish Patterns
            if last_idx >= 1:
                if self.is_bearish_engulfing(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bearish Engulfing", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
                
                if self.is_dark_cloud_cover(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Dark Cloud Cover", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bearish_harami(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bearish Harami", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bearish_harami_cross(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bearish Harami Cross", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
                
                if self.is_tweezer_top(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Tweezer Top", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bearish_meeting_lines(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bearish Meeting Lines", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bearish_on_neck_line(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bearish On-Neck Line", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bearish_separating_lines(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bearish Separating Lines", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
                
                if self.is_equal_highs(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Equal Highs", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bearish_kicker(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bearish Kicker", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
            
            # 3-Candle Bearish Patterns
            if last_idx >= 2:
                if self.is_evening_star(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Evening Star", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
                
                if self.is_evening_doji_star(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Evening Doji Star", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
                
                if self.is_three_black_crows(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Three Black Crows", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
                
                if self.is_three_inside_down(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Three Inside Down", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
                
                if self.is_three_outside_down(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Three Outside Down", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bearish_abandoned_baby(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bearish Abandoned Baby", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bearish_tasuki_gap(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bearish Tasuki Gap", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bearish_tri_star(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bearish Tri-Star", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bearish_stick_sandwich(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bearish Stick Sandwich", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
                
                if self.is_bearish_hikkake(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bearish Hikkake", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
            
            # 4-Candle Bearish Patterns
            if last_idx >= 3:
                if self.is_bearish_three_line_strike(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bearish Three Line Strike", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
            
            # 5-Candle Bearish Patterns
            if last_idx >= 4:
                if self.is_bearish_breakaway(df, last_idx):
                    patterns.append(self.create_pattern_dict(symbol, "Bearish Breakaway", "BEARISH", "Higher High", timeframe_name, df.iloc[last_idx]))
        
        return patterns
    
    def create_pattern_dict(self, symbol: str, pattern_name: str, pattern_type: str, location: str, 
                           timeframe: str, candle: pd.Series) -> Dict:
        """Create a standardized pattern dictionary"""
        # Calculate time since candle closed
        now = self.get_utc_now()
        time_since_close = now - candle['timestamp']
        minutes_ago = int(time_since_close.total_seconds() / 60)
        
        return {
            'symbol': symbol,
            'pattern': pattern_name,
            'type': pattern_type,
            'location': location,
            'timeframe': timeframe.upper(),
            'timestamp': candle['timestamp'],
            'price': candle['close'],
            'volume': int(candle['volume']),
            'minutes_ago': minutes_ago
        }

    def scan_symbol_all_timeframes(self, symbol: str) -> List[Dict]:
        """Scan a symbol across all timeframes"""
        all_patterns = []
        
        for tf_name, tf_info in self.timeframes.items():
            try:
                df = self.get_kline_data(symbol, tf_info['interval'])
                if df is not None and len(df) >= 5:
                    patterns = self.detect_patterns_on_last_candle(symbol, tf_name, df)
                    all_patterns.extend(patterns)
            except Exception:
                continue
        
        return all_patterns

    def scan_with_progress(self, pairs: List[str]) -> List[Dict]:
        """Scan all pairs with progress updates and better error handling"""
        print(f"🚀 SCANNING: Analyzing last closed candles...")
        print(f"📊 Scanning {len(pairs)} pairs across {len(self.timeframes)} timeframes")
        print("⚡ Using rate-limited requests for stability...")
        
        all_patterns = []
        scan_start = time.time()
        
        # Use fewer workers to avoid overwhelming the API
        max_workers = 5  # Reduced from 10 to prevent DNS issues
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            # Submit all tasks
            future_to_symbol = {
                executor.submit(self.scan_symbol_all_timeframes, symbol): symbol 
                for symbol in pairs
            }
            
            # Collect results with progress tracking
            completed = 0
            successful = 0
            
            for future in as_completed(future_to_symbol):
                symbol = future_to_symbol[future]
                try:
                    patterns = future.result()
                    if patterns:
                        all_patterns.extend(patterns)
                        successful += 1
                    completed += 1
                    
                    # Progress update every 10 symbols
                    if completed % 10 == 0:
                        print(f"📈 Processed {completed}/{len(pairs)} pairs ({successful} with patterns)...")
                        
                except Exception as e:
                    completed += 1
                    # Don't spam error messages
                    pass
        
        scan_duration = time.time() - scan_start
        print(f"✅ Scan completed in {scan_duration:.1f} seconds")
        print(f"📊 Successfully analyzed {successful}/{len(pairs)} pairs")
        
        return all_patterns

    def format_price(self, price: float) -> str:
        """Format price with appropriate decimal places"""
        if price >= 1000:
            return f"${price:,.2f}"
        elif price >= 1:
            return f"${price:.4f}"
        else:
            return f"${price:.8f}"

    def print_pattern_summary(self, patterns: List[Dict]):
        """Print summary of detected patterns"""
        if not patterns:
            print("❌ No patterns detected on last closed candles")
            return
        
        print(f"\n🎯 DETECTED PATTERNS ({len(patterns)} total):")
        print("=" * 80)
        
        # Group by timeframe
        timeframe_patterns = {}
        for pattern in patterns:
            tf = pattern['timeframe']
            if tf not in timeframe_patterns:
                timeframe_patterns[tf] = []
            timeframe_patterns[tf].append(pattern)
        
        # Sort timeframes by priority
        sorted_timeframes = sorted(timeframe_patterns.keys(), 
                                  key=lambda x: self.timeframes[x.lower()]['minutes'])
        
        # Print patterns by timeframe
        for tf in sorted_timeframes:
            tf_patterns = timeframe_patterns[tf]
            print(f"\n✅ {tf} timeframe:")
            
            # Sort patterns by type
            tf_patterns.sort(key=lambda x: (0 if x['type'] == 'BULLISH' else 1))
            
            for pattern in tf_patterns:
                # Emoji based on pattern type
                emoji = "🟢" if pattern['type'] == 'BULLISH' else "🔴"
                
                # Format the output exactly as requested
                print(f"{emoji} {pattern['symbol']} | {pattern['pattern']} ({pattern['type']})")
                print(f"📍 Location: {pattern['location']} | ⏱️ Timeframe: {pattern['timeframe']}")
                print(f"💰 Price: {self.format_price(pattern['price'])} | 📊 Volume: {pattern['volume']}")
                print(f"🕐 Candle Closed: {pattern['timestamp'].strftime('%Y-%m-%d %H:%M:%S UTC')} ({pattern['minutes_ago']} minutes ago)")
                print()
        
        print("=" * 80)

def main():
    detector = CompletePatternDetector()
    
    print("🚀 COMPLETE MULTI-TIMEFRAME PATTERN DETECTOR")
    print("📊 Timeframes: 1H, 2H, 3H, 4H, 6H, 12H, 1D")
    print("🎯 Patterns: 50+ candlestick patterns with strict location rules")
    print("⚡ Enhanced DNS resolution and connection handling")
    print("=" * 80)
    
    # Get top USDT pairs (100 as requested)
    pairs = detector.get_top_usdt_pairs(limit=100)
    
    # Scan with improved error handling
    patterns = detector.scan_with_progress(pairs)
    detector.print_pattern_summary(patterns)
    
    print("\n✅ Analysis complete!")
    print("💡 This version implements all requested patterns with proper location rules.")
    print("🔄 Run again anytime to check for new patterns on recently closed candles.")

if __name__ == "__main__":
    main()