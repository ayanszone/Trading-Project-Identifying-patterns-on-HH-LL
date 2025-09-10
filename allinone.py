import requests
import pandas as pd
import numpy as np
import time
from datetime import datetime, timedelta, timezone
import threading
import queue
from typing import Dict, List, Optional, Tuple
from concurrent.futures import ThreadPoolExecutor, as_completed

class MultiTimeframeInstantDetector:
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

    # Traditional Candlestick Patterns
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

    def is_bullish_engulfing(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Engulfing - bullish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        return (prev['close'] < prev['open'] and curr['close'] > curr['open'] and
                curr['open'] < prev['close'] and curr['close'] > prev['open'])

    def is_bearish_engulfing(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Engulfing - bearish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        return (prev['close'] > prev['open'] and curr['close'] < curr['open'] and
                curr['open'] > prev['close'] and curr['close'] < prev['open'])

    def is_doji(self, row: pd.Series) -> bool:
        """Doji - indecision/reversal"""
        body = abs(row['close'] - row['open'])
        range_size = row['high'] - row['low']
        return body <= 0.1 * range_size and range_size > 0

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

    # NEW: Equal Highs/Lows Patterns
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

    def find_higher_highs_lower_lows(self, df: pd.DataFrame, lookback: int = 20) -> Tuple[List[int], List[int]]:
        """Find higher highs and lower lows"""
        higher_highs, lower_lows = [], []
        
        for i in range(lookback, len(df)):
            current_high = df.iloc[i]['high']
            current_low = df.iloc[i]['low']
            
            # Check for higher high
            recent_highs = [df.iloc[j]['high'] for j in range(max(0, i-lookback), i)]
            if recent_highs and current_high > max(recent_highs):
                higher_highs.append(i)
            
            # Check for lower low
            recent_lows = [df.iloc[j]['low'] for j in range(max(0, i-lookback), i)]
            if recent_lows and current_low < min(recent_lows):
                lower_lows.append(i)
        
        return higher_highs, lower_lows

    def detect_patterns_on_last_candle(self, symbol: str, timeframe: str, df: pd.DataFrame) -> List[Dict]:
        """Detect all patterns on the last closed candle"""
        patterns = []
        
        if len(df) < 21:
            return patterns
        
        # Get the last completed candle (not the current forming one)
        last_idx = len(df) - 2  # -2 because last candle might still be forming
        last_candle = df.iloc[last_idx]
        
        # Find market structure
        higher_highs, lower_lows = self.find_higher_highs_lower_lows(df)
        equal_highs = self.find_equal_highs(df)
        equal_lows = self.find_equal_lows(df)
        
        # Traditional patterns
        pattern_checks = [
            (self.is_hammer(last_candle), 'Hammer', 'BULLISH'),
            (self.is_inverted_hammer(last_candle), 'Inverted Hammer', 'BULLISH'),
            (self.is_shooting_star(last_candle), 'Shooting Star', 'BEARISH'),
            (self.is_hanging_man(last_candle), 'Hanging Man', 'BEARISH'),
            (self.is_doji(last_candle), 'Doji', 'NEUTRAL'),
            (self.is_bullish_engulfing(df, last_idx), 'Bullish Engulfing', 'BULLISH'),
            (self.is_bearish_engulfing(df, last_idx), 'Bearish Engulfing', 'BEARISH'),
            (self.is_morning_star(df, last_idx), 'Morning Star', 'BULLISH'),
            (self.is_evening_star(df, last_idx), 'Evening Star', 'BEARISH'),
        ]
        
        for condition, pattern_name, signal_type in pattern_checks:
            if condition:
                location = "N/A"
                if last_idx in higher_highs:
                    location = "Higher High"
                elif last_idx in lower_lows:
                    location = "Lower Low"
                
                patterns.append({
                    'symbol': symbol,
                    'pattern': pattern_name,
                    'type': signal_type,
                    'location': location,
                    'timeframe': timeframe.upper(),
                    'timestamp': last_candle['timestamp'],
                    'price': last_candle['close'],
                    'volume': last_candle['volume']
                })
        
        # Equal Highs/Lows patterns
        if last_idx in equal_highs:
            patterns.append({
                'symbol': symbol,
                'pattern': 'Equal Highs',
                'type': 'BEARISH',
                'location': 'Resistance Level',
                'timeframe': timeframe.upper(),
                'timestamp': last_candle['timestamp'],
                'price': last_candle['close'],
                'volume': last_candle['volume']
            })
        
        if last_idx in equal_lows:
            patterns.append({
                'symbol': symbol,
                'pattern': 'Equal Lows',
                'type': 'BULLISH',
                'location': 'Support Level',
                'timeframe': timeframe.upper(),
                'timestamp': last_candle['timestamp'],
                'price': last_candle['close'],
                'volume': last_candle['volume']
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

    def print_pattern_summary(self, patterns: List[Dict]):
        """Print summary of detected patterns"""
        if not patterns:
            print("❌ No patterns detected on last closed candles")
            return
        
        print(f"\n🎯 DETECTED PATTERNS ({len(patterns)} total):")
        print("=" * 80)
        
        # Group by type
        bullish = [p for p in patterns if p['type'] == 'BULLISH']
        bearish = [p for p in patterns if p['type'] == 'BEARISH']
        neutral = [p for p in patterns if p['type'] == 'NEUTRAL']
        
        # Print bullish patterns
        if bullish:
            print(f"🟢 BULLISH PATTERNS ({len(bullish)}):")
            for pattern in bullish:
                print(f"   {pattern['pattern']} detected on {pattern['symbol']} – {pattern['timeframe']} timeframe")
        
        # Print bearish patterns
        if bearish:
            print(f"🔴 BEARISH PATTERNS ({len(bearish)}):")
            for pattern in bearish:
                print(f"   {pattern['pattern']} detected on {pattern['symbol']} – {pattern['timeframe']} timeframe")
        
        # Print neutral patterns
        if neutral:
            print(f"⚪ NEUTRAL PATTERNS ({len(neutral)}):")
            for pattern in neutral:
                print(f"   {pattern['pattern']} detected on {pattern['symbol']} – {pattern['timeframe']} timeframe")
        
        print("=" * 80)

    def get_next_candle_close_time(self) -> Tuple[datetime, str]:
        """Get the next candle close time across all timeframes"""
        now = self.get_utc_now()
        next_closes = []
        
        for tf_name, tf_info in self.timeframes.items():
            minutes = tf_info['minutes']
            
            # Calculate next close for this timeframe
            if tf_name == '1d':
                # Daily candles close at midnight UTC
                next_close = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
            else:
                # For hourly timeframes
                current_hour = now.hour
                hours_since_start = current_hour % (minutes // 60)
                next_close_hour = current_hour + ((minutes // 60) - hours_since_start)
                
                if next_close_hour >= 24:
                    next_close = (now + timedelta(days=1)).replace(hour=next_close_hour - 24, minute=0, second=0, microsecond=0)
                else:
                    next_close = now.replace(hour=next_close_hour, minute=0, second=0, microsecond=0)
            
            next_closes.append((next_close, tf_name))
        
        # Return the earliest next close
        next_closes.sort(key=lambda x: x[0])
        return next_closes[0]

    def start_monitoring(self, pairs: List[str]):
        """Start continuous monitoring after initial scan"""
        print(f"\n⏰ STARTING CONTINUOUS MONITORING...")
        
        while True:
            try:
                next_close_time, next_timeframe = self.get_next_candle_close_time()
                now = self.get_utc_now()
                wait_seconds = (next_close_time - now).total_seconds()
                
                if wait_seconds > 60:
                    wait_minutes = int(wait_seconds / 60)
                    print(f"⏳ Next check in: {wait_minutes} minutes ({next_timeframe.upper()} candle closes at {next_close_time.strftime('%H:%M UTC')})")
                    time.sleep(60)  # Check every minute
                    continue
                
                if wait_seconds > 0:
                    print(f"🚨 {next_timeframe.upper()} candle closing in {int(wait_seconds)} seconds...")
                    time.sleep(wait_seconds + 10)  # Wait + buffer
                
                # Quick scan for new patterns
                print(f"🔍 Scanning for new {next_timeframe.upper()} patterns...")
                patterns = self.instant_scan_all_pairs(pairs)
                
                if patterns:
                    self.print_pattern_summary(patterns)
                else:
                    print("✅ No new patterns detected")
                
            except KeyboardInterrupt:
                print("\n⏹️ Monitoring stopped.")
                break
            except Exception as e:
                print(f"❌ Error: {e}")
                time.sleep(60)

def main():
    detector = MultiTimeframeInstantDetector()
    
    print("🚀 MULTI-TIMEFRAME INSTANT PATTERN DETECTOR")
    print("📊 Timeframes: 1H, 2H, 3H, 4H, 6H, 12H, 1D")
    print("🎯 Patterns: Traditional + Equal Highs/Lows")
    print("⚡ Instant analysis of last closed candles")
    print("=" * 80)
    
    # Get top 500 USDT pairs
    pairs = detector.get_top_500_usdt_pairs()
    
    # INSTANT SCAN of last closed candles
    patterns = detector.instant_scan_all_pairs(pairs)
    detector.print_pattern_summary(patterns)
    
    # Start continuous monitoring
    detector.start_monitoring(pairs)

if __name__ == "__main__":
    main()
