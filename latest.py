import requests
import pandas as pd
import numpy as np
import time
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

class ImprovedMultiTimeframeDetector:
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
        self.min_request_interval = 0.1  # 100ms between requests
        
        # Setup session with retry strategy
        self.session = requests.Session()
        retry_strategy = Retry(
            total=3,
            backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504],
        )
        adapter = HTTPAdapter(max_retries=retry_strategy)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
        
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
        """Get top USDT trading pairs by volume (reduced number for better performance)"""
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

    # Pattern detection methods (same as before)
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

    def is_doji(self, row: pd.Series) -> bool:
        """Doji - indecision/reversal"""
        body = abs(row['close'] - row['open'])
        range_size = row['high'] - row['low']
        return body <= 0.1 * range_size and range_size > 0

    def is_bullish_engulfing(self, df: pd.DataFrame, idx: int) -> bool:
        """Bullish Engulfing - bullish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        return (prev['close'] < prev['open'] and
                curr['close'] > curr['open'] and
                curr['open'] < prev['close'] and
                curr['close'] > prev['open'])

    def is_bearish_engulfing(self, df: pd.DataFrame, idx: int) -> bool:
        """Bearish Engulfing - bearish reversal"""
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        return (prev['close'] > prev['open'] and
                curr['close'] < curr['open'] and
                curr['open'] > prev['close'] and
                curr['close'] < prev['open'])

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
        last_idx = len(df) - 2
        last_candle = df.iloc[last_idx]
        
        # Find market structure
        higher_highs, lower_lows = self.find_higher_highs_lower_lows(df)
        
        # Check if last candle is at a higher high or lower low
        is_higher_high = last_idx in higher_highs
        is_lower_low = last_idx in lower_lows
        
        # Pattern checks with location validation
        pattern_checks = [
            # Bullish patterns - only at lower lows
            (self.is_hammer(last_candle), 'Hammer', 'BULLISH', is_lower_low),
            (self.is_inverted_hammer(last_candle), 'Inverted Hammer', 'BULLISH', is_lower_low),
            (self.is_bullish_engulfing(df, last_idx), 'Bullish Engulfing', 'BULLISH', is_lower_low),
            (self.is_morning_star(df, last_idx), 'Morning Star', 'BULLISH', is_lower_low),
            
            # Bearish patterns - only at higher highs
            (self.is_shooting_star(last_candle), 'Shooting Star', 'BEARISH', is_higher_high),
            (self.is_hanging_man(last_candle), 'Hanging Man', 'BEARISH', is_higher_high),
            (self.is_bearish_engulfing(df, last_idx), 'Bearish Engulfing', 'BEARISH', is_higher_high),
            (self.is_evening_star(df, last_idx), 'Evening Star', 'BEARISH', is_higher_high),
            
            # Neutral patterns - anywhere
            (self.is_doji(last_candle), 'Doji', 'NEUTRAL', True)
        ]
        
        for condition, pattern_name, signal_type, valid_location in pattern_checks:
            if condition and valid_location:
                location = "Higher High" if is_higher_high else "Lower Low" if is_lower_low else "N/A"
                
                # Calculate time since candle closed
                now = self.get_utc_now()
                time_since_close = now - last_candle['timestamp']
                minutes_ago = int(time_since_close.total_seconds() / 60)
                
                patterns.append({
                    'symbol': symbol,
                    'pattern': pattern_name,
                    'type': signal_type,
                    'location': location,
                    'timeframe': timeframe_name.upper(),
                    'timestamp': last_candle['timestamp'],
                    'price': last_candle['close'],
                    'volume': int(last_candle['volume']),
                    'minutes_ago': minutes_ago
                })
        
        return patterns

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
        max_workers = 10  # Reduced from 50
        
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
            tf_patterns.sort(key=lambda x: (0 if x['type'] == 'BULLISH' else 
                                          1 if x['type'] == 'BEARISH' else 2))
            
            for pattern in tf_patterns:
                # Emoji based on pattern type
                emoji = "🟢" if pattern['type'] == 'BULLISH' else "🔴" if pattern['type'] == 'BEARISH' else "⚪"
                
                # Format the output exactly as requested
                print(f"{emoji} {pattern['symbol']} | {pattern['pattern']} ({pattern['type']})")
                print(f"📍 Location: {pattern['location']} | ⏱️ Timeframe: {pattern['timeframe']}")
                print(f"💰 Price: {self.format_price(pattern['price'])} | 📊 Volume: {pattern['volume']}")
                print(f"🕐 Candle Closed: {pattern['timestamp'].strftime('%Y-%m-%d %H:%M:%S UTC')} ({pattern['minutes_ago']} minutes ago)")
                print()
        
        print("=" * 80)

def main():
    detector = ImprovedMultiTimeframeDetector()
    
    print("🚀 IMPROVED MULTI-TIMEFRAME PATTERN DETECTOR")
    print("📊 Timeframes: 1H, 2H, 3H, 4H, 6H, 12H, 1D")
    print("🎯 Patterns: Traditional candlestick patterns")
    print("⚡ Rate-limited requests for API stability")
    print("=" * 80)
    
    # Get top USDT pairs (reduced number for better performance)
    pairs = detector.get_top_usdt_pairs(limit=100)
    
    # Scan with improved error handling
    patterns = detector.scan_with_progress(pairs)
    detector.print_pattern_summary(patterns)
    
    print("\n✅ Analysis complete!")
    print("💡 This version uses rate limiting to prevent API timeouts.")
    print("🔄 Run again anytime to check for new patterns on recently closed candles.")

if __name__ == "__main__":
    main()
