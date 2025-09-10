# import requests
# import pandas as pd
# import numpy as np
# import time
# from datetime import datetime, timedelta, timezone
# import json
# from typing import Dict, List, Tuple, Optional
# import threading
# import queue
# import os
# import warnings

# warnings.filterwarnings("ignore")

# class RealImmediateDetector:
#     def __init__(self):
#         # Use Binance API which has better coverage and 1h timeframe
#         self.base_url = "https://api.binance.com/api/v3"
#         self.signal_queue = queue.Queue()
#         self.monitored_coins = []
#         self.last_signals = {}
#         self.last_candle_timestamps = {}
        
#         # Only 55-minute timeframe (we'll use 1h and adjust)
#         self.timeframe = '55m'
        
#     def get_utc_now(self) -> datetime:
#         """Get current UTC time"""
#         return datetime.now(timezone.utc)
        
#     def get_valid_binance_pairs(self, limit: int = 200) -> List[str]:
#         """Get valid USDT pairs from Binance that actually exist"""
#         try:
#             print("🔍 Fetching valid pairs from Binance...")
            
#             # Get exchange info to see what pairs exist
#             response = requests.get(f"{self.base_url}/exchangeInfo", timeout=10)
#             if response.status_code != 200:
#                 print(f"❌ Error getting exchange info: {response.status_code}")
#                 return self.get_fallback_pairs()
            
#             data = response.json()
#             valid_pairs = []
            
#             for symbol_info in data['symbols']:
#                 symbol = symbol_info['symbol']
#                 if (symbol.endswith('USDT') and 
#                     symbol_info['status'] == 'TRADING' and
#                     symbol not in ['USDCUSDT', 'BUSDUSDT', 'TUSDUSDT']):
#                     valid_pairs.append(symbol)
            
#             # Sort by volume/popularity (get top pairs)
#             print(f"✅ Found {len(valid_pairs)} valid USDT pairs")
#             return valid_pairs[:limit]
            
#         except Exception as e:
#             print(f"❌ Error getting valid pairs: {e}")
#             return self.get_fallback_pairs()
    
#     def get_fallback_pairs(self) -> List[str]:
#         """Fallback pairs that definitely exist on Binance"""
#         return [
#             'BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'XRPUSDT', 'ADAUSDT',
#             'DOGEUSDT', 'SOLUSDT', 'TRXUSDT', 'DOTUSDT', 'MATICUSDT',
#             'LTCUSDT', 'AVAXUSDT', 'LINKUSDT', 'ATOMUSDT', 'UNIUSDT',
#             'FILUSDT', 'ETCUSDT', 'XLMUSDT', 'ALGOUSDT', 'VETUSDT'
#         ]

#     def get_ohlcv_data(self, symbol: str, hours: int = 100) -> Optional[pd.DataFrame]:
#         """Get OHLCV data from Binance"""
#         try:
#             # Use 1h interval (Binance uses '1h' not '3600')
#             url = f"{self.base_url}/klines"
#             params = {
#                 'symbol': symbol,
#                 'interval': '1h',
#                 'limit': hours
#             }
            
#             response = requests.get(url, params=params, timeout=10)
#             if response.status_code == 200:
#                 data = response.json()
#                 if not data:
#                     return None
                
#                 # Binance klines format: [timestamp, open, high, low, close, volume, ...]
#                 df = pd.DataFrame(data, columns=[
#                     'timestamp', 'open', 'high', 'low', 'close', 'volume',
#                     'close_time', 'quote_volume', 'trades', 'taker_buy_base',
#                     'taker_buy_quote', 'ignore'
#                 ])
                
#                 # Keep only needed columns
#                 df = df[['timestamp', 'open', 'high', 'low', 'close', 'volume']].copy()
                
#                 # Convert timestamp from milliseconds to datetime
#                 df['timestamp'] = pd.to_datetime(df['timestamp'], unit='ms', utc=True)
                
#                 # Convert price/volume columns to float
#                 for col in ['open', 'high', 'low', 'close', 'volume']:
#                     df[col] = pd.to_numeric(df[col], errors='coerce')
                
#                 df = df.sort_values('timestamp').reset_index(drop=True)
                
#                 # Convert to 55-minute timeframe
#                 df_55m = self.convert_to_55m(df)
                
#                 return df_55m
#             else:
#                 return None
                
#         except Exception as e:
#             return None

#     def convert_to_55m(self, df_1h: pd.DataFrame) -> pd.DataFrame:
#         """Convert 1h data to 55m using proper resampling"""
#         try:
#             if len(df_1h) < 3:
#                 return df_1h
                
#             df = df_1h.copy()
#             df.set_index('timestamp', inplace=True)
            
#             # Resample to 55-minute intervals
#             df_55m = df.resample('55min').agg({
#                 'open': 'first',
#                 'high': 'max', 
#                 'low': 'min',
#                 'close': 'last',
#                 'volume': 'sum'
#             }).dropna()
            
#             df_55m.reset_index(inplace=True)
#             return df_55m
            
#         except Exception:
#             return df_1h

#     def is_new_candle_immediate(self, symbol: str, timestamp: datetime) -> bool:
#         """Check if this candle just closed (within last 5 minutes)"""
#         key = f"{symbol}_55m"
#         current_time = self.get_utc_now()
        
#         # Check if candle closed within last 5 minutes (immediate)
#         time_diff = (current_time - timestamp.replace(tzinfo=timezone.utc)).total_seconds()
        
#         if time_diff > 300:  # More than 5 minutes old
#             return False
            
#         # Check if we've already processed this exact candle
#         if key in self.last_candle_timestamps:
#             if timestamp <= self.last_candle_timestamps[key]:
#                 return False
        
#         self.last_candle_timestamps[key] = timestamp
#         return True

#     # Pattern detection methods (keeping all your exact patterns)
#     def is_hammer(self, row: pd.Series) -> bool:
#         """Detect Hammer pattern"""
#         body = abs(row['close'] - row['open'])
#         upper_shadow = row['high'] - max(row['open'], row['close'])
#         lower_shadow = min(row['open'], row['close']) - row['low']
        
#         return (lower_shadow >= 2 * body and 
#                 upper_shadow <= 0.1 * body and 
#                 body > 0)

#     def is_inverted_hammer(self, row: pd.Series) -> bool:
#         """Detect Inverted Hammer pattern"""
#         body = abs(row['close'] - row['open'])
#         upper_shadow = row['high'] - max(row['open'], row['close'])
#         lower_shadow = min(row['open'], row['close']) - row['low']
        
#         return (upper_shadow >= 2 * body and 
#                 lower_shadow <= 0.1 * body and 
#                 body > 0)

#     def is_bullish_engulfing(self, df: pd.DataFrame, idx: int) -> bool:
#         """Detect Bullish Engulfing pattern"""
#         if idx < 1:
#             return False
        
#         prev = df.iloc[idx - 1]
#         curr = df.iloc[idx]
        
#         return (prev['close'] < prev['open'] and  # Previous red
#                 curr['close'] > curr['open'] and  # Current green
#                 curr['open'] < prev['close'] and  # Current opens below prev close
#                 curr['close'] > prev['open'])     # Current closes above prev open

#     def is_shooting_star(self, row: pd.Series) -> bool:
#         """Detect Shooting Star pattern"""
#         body = abs(row['close'] - row['open'])
#         upper_shadow = row['high'] - max(row['open'], row['close'])
#         lower_shadow = min(row['open'], row['close']) - row['low']
        
#         return (upper_shadow >= 2 * body and 
#                 lower_shadow <= 0.1 * body and 
#                 row['close'] < row['open'])

#     def is_bearish_engulfing(self, df: pd.DataFrame, idx: int) -> bool:
#         """Detect Bearish Engulfing pattern"""
#         if idx < 1:
#             return False
        
#         prev = df.iloc[idx - 1]
#         curr = df.iloc[idx]
        
#         return (prev['close'] > prev['open'] and  # Previous green
#                 curr['close'] < curr['open'] and  # Current red
#                 curr['open'] > prev['close'] and  # Current opens above prev close
#                 curr['close'] < prev['open'])     # Current closes below prev open

#     def find_higher_highs_lower_lows(self, df: pd.DataFrame, lookback: int = 20) -> Tuple[List[int], List[int]]:
#         """Find higher highs and lower lows"""
#         higher_highs = []
#         lower_lows = []
        
#         for i in range(lookback, len(df)):
#             # Check for higher high
#             current_high = df.iloc[i]['high']
#             is_hh = True
#             for j in range(max(0, i - lookback), i):
#                 if df.iloc[j]['high'] >= current_high:
#                     is_hh = False
#                     break
#             if is_hh:
#                 higher_highs.append(i)
            
#             # Check for lower low
#             current_low = df.iloc[i]['low']
#             is_ll = True
#             for j in range(max(0, i - lookback), i):
#                 if df.iloc[j]['low'] <= current_low:
#                     is_ll = False
#                     break
#             if is_ll:
#                 lower_lows.append(i)
        
#         return higher_highs, lower_lows

#     def detect_immediate_patterns(self, symbol: str, df: pd.DataFrame) -> List[Dict]:
#         """Detect patterns ONLY on candles that just closed"""
#         signals = []
        
#         if len(df) < 21:
#             return signals
        
#         # Find higher highs and lower lows
#         higher_highs, lower_lows = self.find_higher_highs_lower_lows(df)
        
#         # Check ONLY the most recent completed candle
#         i = len(df) - 1
#         current_candle = df.iloc[i]
        
#         # CRITICAL: Only process if candle JUST closed (within 5 minutes)
#         if not self.is_new_candle_immediate(symbol, current_candle['timestamp']):
#             return signals
        
#         # Bullish patterns at lower lows
#         if i in lower_lows:
#             patterns = []
            
#             if self.is_hammer(current_candle):
#                 patterns.append('Hammer')
#             if self.is_inverted_hammer(current_candle):
#                 patterns.append('Inverted Hammer')
#             if self.is_bullish_engulfing(df, i):
#                 patterns.append('Bullish Engulfing')
            
#             for pattern in patterns:
#                 signals.append({
#                     'symbol': symbol,
#                     'pattern': pattern,
#                     'type': 'BULLISH',
#                     'location': 'Lower Low',
#                     'timeframe': '55m',
#                     'timestamp': current_candle['timestamp'],
#                     'price': current_candle['close'],
#                     'volume': current_candle['volume']
#                 })

#         # Bearish patterns at higher highs
#         if i in higher_highs:
#             patterns = []
            
#             if self.is_shooting_star(current_candle):
#                 patterns.append('Shooting Star')
#             if self.is_bearish_engulfing(df, i):
#                 patterns.append('Bearish Engulfing')
            
#             for pattern in patterns:
#                 signals.append({
#                     'symbol': symbol,
#                     'pattern': pattern,
#                     'type': 'BEARISH',
#                     'location': 'Higher High',
#                     'timeframe': '55m',
#                     'timestamp': current_candle['timestamp'],
#                     'price': current_candle['close'],
#                     'volume': current_candle['volume']
#                 })
        
#         return signals

#     def process_coin_immediate(self, symbol: str) -> None:
#         """Process coin for immediate signals only"""
#         try:
#             df = self.get_ohlcv_data(symbol)
#             if df is not None and len(df) > 21:
#                 signals = self.detect_immediate_patterns(symbol, df)
                
#                 for signal in signals:
#                     # Double-check timing before adding to queue
#                     time_diff = (self.get_utc_now() - signal['timestamp'].replace(tzinfo=timezone.utc)).total_seconds()
#                     if time_diff <= 300:  # Only signals within 5 minutes
#                         self.signal_queue.put(signal)
                        
#         except Exception:
#             pass

#     def print_immediate_signal(self, signal: Dict) -> None:
#         """Print truly immediate signal"""
#         timestamp = signal['timestamp'].strftime('%Y-%m-%d %H:%M:%S UTC')
#         now = self.get_utc_now()
#         seconds_ago = int((now - signal['timestamp'].replace(tzinfo=timezone.utc)).total_seconds())
        
#         if seconds_ago < 60:
#             time_ago = f"{seconds_ago} seconds ago"
#         else:
#             time_ago = f"{seconds_ago // 60} minutes {seconds_ago % 60} seconds ago"
        
#         emoji = "🟢" if signal['type'] == 'BULLISH' else "🔴"
        
#         print(f"\n🚨 IMMEDIATE SIGNAL - CANDLE JUST CLOSED 🚨")
#         print(f"{emoji} {signal['symbol']} | {signal['pattern']} ({signal['type']})")
#         print(f"📍 Location: {signal['location']} | ⏱️ Timeframe: {signal['timeframe']}")
#         print(f"💰 Price: ${signal['price']:.4f} | 📊 Volume: {signal['volume']:.0f}")
#         print(f"🕐 Candle Closed: {timestamp} ({time_ago})")
#         print("=" * 70)

#     def monitor_immediate(self, coins: List[str]) -> None:
#         """Monitor for truly immediate signals"""
#         print(f"🚨 REAL IMMEDIATE DETECTOR - FIXED")
#         print(f"🎯 Monitoring {len(coins)} valid pairs")
#         print("⚡ ONLY signals within 5 minutes of candle close")
#         print("🔧 Using Binance API with valid pairs")
#         print("⏱️ 55-minute timeframe (converted from 1h)")
#         print("\n" + "="*80 + "\n")
        
#         scan_count = 0
#         while True:
#             try:
#                 scan_count += 1
#                 start_time = time.time()
                
#                 # Process coins in smaller batches for speed
#                 batch_size = 10
#                 for i in range(0, len(coins), batch_size):
#                     batch = coins[i:i + batch_size]
#                     threads = []
                    
#                     for coin in batch:
#                         thread = threading.Thread(target=self.process_coin_immediate, args=(coin,))
#                         threads.append(thread)
#                         thread.start()
                    
#                     for thread in threads:
#                         thread.join()
                    
#                     # Print signals immediately
#                     while not self.signal_queue.empty():
#                         signal = self.signal_queue.get()
#                         self.print_immediate_signal(signal)
                
#                 scan_duration = time.time() - start_time
                
#                 # Scan every 60 seconds to catch new candle closes
#                 if scan_duration < 60:
#                     time.sleep(60 - scan_duration)
                
#                 if scan_count % 5 == 0:
#                     current_time = self.get_utc_now().strftime('%H:%M:%S UTC')
#                     print(f"⚡ Scan #{scan_count} completed in {scan_duration:.1f}s - {current_time}")
                
#             except KeyboardInterrupt:
#                 print("\n⏹️ Monitoring stopped.")
#                 break
#             except Exception as e:
#                 print(f"❌ Error: {e}")
#                 time.sleep(60)

# def main():
#     detector = RealImmediateDetector()
    
#     print("🚨 REAL IMMEDIATE DETECTOR - FIXED VERSION")
#     print("⚡ Only signals within 5 minutes of candle close")
#     print("🔧 Using Binance API with valid pairs")
#     print("📊 55-minute timeframe detection")
#     print("📍 Bullish at Lower Lows, Bearish at Higher Highs")
    
#     coins = detector.get_valid_binance_pairs(100)
    
#     print(f"✅ Ready to monitor {len(coins)} valid pairs")
#     detector.monitor_immediate(coins)

# if __name__ == "__main__":
#     main()
import requests
import pandas as pd
import numpy as np
import time
from datetime import datetime, timedelta, timezone
import threading
import queue
from typing import Dict, List, Optional

class Instant45MinDetector:
    def __init__(self):
        self.base_url = "https://api.binance.com/api/v3"
        self.signal_queue = queue.Queue()
        self.processed_candles = set()  # Track processed candles to avoid duplicates
        
    def get_utc_now(self) -> datetime:
        return datetime.now(timezone.utc)
    
    def get_next_45m_close_time(self) -> datetime:
        """Calculate exactly when the next 45-minute candle closes"""
        now = self.get_utc_now()
        
        # 45-minute intervals: 00:00, 00:45, 01:30, 02:15, 03:00, etc.
        minutes_since_midnight = now.hour * 60 + now.minute
        intervals_passed = minutes_since_midnight // 45
        next_interval_start = (intervals_passed + 1) * 45
        
        if next_interval_start >= 1440:  # Next day
            next_close = now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
        else:
            hours = next_interval_start // 60
            minutes = next_interval_start % 60
            next_close = now.replace(hour=hours, minute=minutes, second=0, microsecond=0)
        
        return next_close
    
    def get_last_45m_close_time(self) -> datetime:
        """Get the timestamp of the last completed 45-minute candle"""
        now = self.get_utc_now()
        minutes_since_midnight = now.hour * 60 + now.minute
        intervals_passed = minutes_since_midnight // 45
        last_interval_start = intervals_passed * 45
        
        hours = last_interval_start // 60
        minutes = last_interval_start % 60
        last_close = now.replace(hour=hours, minute=minutes, second=0, microsecond=0)
        
        return last_close

    def get_valid_pairs(self) -> List[str]:
        """Get top trading pairs from Binance"""
        try:
            # Get 24hr ticker to find most active pairs
            response = requests.get(f"{self.base_url}/ticker/24hr", timeout=10)
            if response.status_code == 200:
                tickers = response.json()
                
                # Filter USDT pairs and sort by volume
                usdt_pairs = [
                    ticker['symbol'] for ticker in tickers 
                    if ticker['symbol'].endswith('USDT') and 
                    float(ticker['quoteVolume']) > 1000000  # Min volume filter
                ]
                
                # Sort by volume (descending)
                usdt_pairs.sort(key=lambda x: float([t['quoteVolume'] for t in tickers if t['symbol'] == x][0]), reverse=True)
                
                return usdt_pairs[:100]  # Top 100
            
        except Exception as e:
            print(f"Error getting pairs: {e}")
        
        # Fallback pairs
        return [
            'BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'XRPUSDT', 'ADAUSDT',
            'DOGEUSDT', 'SOLUSDT', 'TRXUSDT', 'DOTUSDT', 'MATICUSDT',
            'LTCUSDT', 'AVAXUSDT', 'LINKUSDT', 'ATOMUSDT', 'UNIUSDT'
        ]

    def get_45m_data(self, symbol: str) -> Optional[pd.DataFrame]:
        """Get 1h data and convert to 45m intervals"""
        try:
            # Get more 1h candles to have enough data for 45m conversion
            response = requests.get(f"{self.base_url}/klines", params={
                'symbol': symbol,
                'interval': '1h',
                'limit': 200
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
            
            # Convert to 45-minute intervals
            df_45m = self.convert_to_45m(df)
            return df_45m
            
        except Exception:
            return None

    def convert_to_45m(self, df_1h: pd.DataFrame) -> pd.DataFrame:
        """Convert 1h data to 45m using proper aggregation"""
        try:
            if len(df_1h) < 3:
                return df_1h
            
            df = df_1h.copy()
            df.set_index('timestamp', inplace=True)
            
            # Resample to 45-minute intervals
            df_45m = df.resample('45min').agg({
                'open': 'first',
                'high': 'max',
                'low': 'min', 
                'close': 'last',
                'volume': 'sum'
            }).dropna()
            
            df_45m.reset_index(inplace=True)
            return df_45m
            
        except Exception:
            return df_1h

    # Pattern Detection Methods
    def is_hammer(self, row: pd.Series) -> bool:
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - max(row['open'], row['close'])
        lower_shadow = min(row['open'], row['close']) - row['low']
        return (lower_shadow >= 2 * body and upper_shadow <= 0.1 * body and body > 0)

    def is_inverted_hammer(self, row: pd.Series) -> bool:
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - max(row['open'], row['close'])
        lower_shadow = min(row['open'], row['close']) - row['low']
        return (upper_shadow >= 2 * body and lower_shadow <= 0.1 * body and body > 0)

    def is_bullish_engulfing(self, df: pd.DataFrame, idx: int) -> bool:
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        return (prev['close'] < prev['open'] and curr['close'] > curr['open'] and
                curr['open'] < prev['close'] and curr['close'] > prev['open'])

    def is_shooting_star(self, row: pd.Series) -> bool:
        body = abs(row['close'] - row['open'])
        upper_shadow = row['high'] - max(row['open'], row['close'])
        lower_shadow = min(row['open'], row['close']) - row['low']
        return (upper_shadow >= 2 * body and lower_shadow <= 0.1 * body and row['close'] < row['open'])

    def is_bearish_engulfing(self, df: pd.DataFrame, idx: int) -> bool:
        if idx < 1:
            return False
        prev, curr = df.iloc[idx-1], df.iloc[idx]
        return (prev['close'] > prev['open'] and curr['close'] < curr['open'] and
                curr['open'] > prev['close'] and curr['close'] < prev['open'])

    def find_higher_highs_lower_lows(self, df: pd.DataFrame, lookback: int = 20) -> tuple:
        higher_highs, lower_lows = [], []
        
        for i in range(lookback, len(df)):
            current_high = df.iloc[i]['high']
            current_low = df.iloc[i]['low']
            
            # Check for higher high
            if all(df.iloc[j]['high'] < current_high for j in range(max(0, i-lookback), i)):
                higher_highs.append(i)
            
            # Check for lower low  
            if all(df.iloc[j]['low'] > current_low for j in range(max(0, i-lookback), i)):
                lower_lows.append(i)
        
        return higher_highs, lower_lows

    def detect_instant_patterns(self, symbol: str, df: pd.DataFrame, target_close_time: datetime) -> List[Dict]:
        """Detect patterns INSTANTLY on the just-closed candle"""
        signals = []
        
        if len(df) < 21:
            return signals
        
        # Find the candle that just closed at target_close_time
        target_candle_idx = None
        for i, row in df.iterrows():
            candle_time = row['timestamp'].replace(tzinfo=timezone.utc)
            if abs((candle_time - target_close_time).total_seconds()) < 300:  # Within 5 minutes
                target_candle_idx = i
                break
        
        if target_candle_idx is None:
            return signals
        
        # Create unique identifier for this candle
        candle_id = f"{symbol}_{target_close_time.strftime('%Y%m%d_%H%M')}"
        if candle_id in self.processed_candles:
            return signals  # Already processed
        
        self.processed_candles.add(candle_id)
        
        # Find higher highs and lower lows
        higher_highs, lower_lows = self.find_higher_highs_lower_lows(df)
        
        current_candle = df.iloc[target_candle_idx]
        
        # Bullish patterns at lower lows
        if target_candle_idx in lower_lows:
            patterns = []
            if self.is_hammer(current_candle):
                patterns.append('Hammer')
            if self.is_inverted_hammer(current_candle):
                patterns.append('Inverted Hammer')
            if self.is_bullish_engulfing(df, target_candle_idx):
                patterns.append('Bullish Engulfing')
            
            for pattern in patterns:
                signals.append({
                    'symbol': symbol,
                    'pattern': pattern,
                    'type': 'BULLISH',
                    'location': 'Lower Low',
                    'timeframe': '45m',
                    'timestamp': target_close_time,
                    'price': current_candle['close'],
                    'volume': current_candle['volume']
                })

        # Bearish patterns at higher highs
        if target_candle_idx in higher_highs:
            patterns = []
            if self.is_shooting_star(current_candle):
                patterns.append('Shooting Star')
            if self.is_bearish_engulfing(df, target_candle_idx):
                patterns.append('Bearish Engulfing')
            
            for pattern in patterns:
                signals.append({
                    'symbol': symbol,
                    'pattern': pattern,
                    'type': 'BEARISH',
                    'location': 'Higher High',
                    'timeframe': '45m',
                    'timestamp': target_close_time,
                    'price': current_candle['close'],
                    'volume': current_candle['volume']
                })
        
        return signals

    def process_symbol_instant(self, symbol: str, target_close_time: datetime):
        """Process symbol instantly for the target candle close time"""
        try:
            df = self.get_45m_data(symbol)
            if df is not None and len(df) > 21:
                signals = self.detect_instant_patterns(symbol, df, target_close_time)
                for signal in signals:
                    self.signal_queue.put(signal)
        except Exception:
            pass

    def print_instant_signal(self, signal: Dict):
        """Print instant signal"""
        now = self.get_utc_now()
        seconds_since_close = int((now - signal['timestamp']).total_seconds())
        
        emoji = "🟢" if signal['type'] == 'BULLISH' else "🔴"
        
        print(f"\n⚡ INSTANT SIGNAL - DETECTED IN {seconds_since_close} SECONDS ⚡")
        print(f"{emoji} {signal['symbol']} | {signal['pattern']} ({signal['type']})")
        print(f"📍 Location: {signal['location']} | ⏱️ Timeframe: {signal['timeframe']}")
        print(f"💰 Price: ${signal['price']:.4f} | 📊 Volume: {signal['volume']:.0f}")
        print(f"🕐 Candle Closed: {signal['timestamp'].strftime('%H:%M:%S UTC')}")
        print(f"⚡ Detection Speed: {seconds_since_close} seconds after close")
        print("=" * 70)

    def wait_for_candle_close_and_scan(self, coins: List[str]):
        """Wait for exact candle close time and scan instantly"""
        print(f"⚡ INSTANT 45-MINUTE DETECTOR")
        print(f"🎯 Monitoring {len(coins)} pairs")
        print(f"⏱️ 45-minute timeframe")
        print(f"🚀 INSTANT detection after candle close")
        print("=" * 70)
        
        while True:
            try:
                # Calculate next candle close time
                next_close = self.get_next_45m_close_time()
                now = self.get_utc_now()
                
                wait_seconds = (next_close - now).total_seconds()
                
                if wait_seconds > 60:
                    print(f"⏳ Next 45m candle closes at {next_close.strftime('%H:%M:%S UTC')} ({int(wait_seconds/60)} min {int(wait_seconds%60)} sec)")
                    time.sleep(60)  # Check every minute
                    continue
                
                if wait_seconds > 0:
                    print(f"🚨 45m candle closing in {int(wait_seconds)} seconds...")
                    time.sleep(wait_seconds + 5)  # Wait for candle to close + 5 sec buffer
                
                # INSTANT SCAN - Process all coins immediately
                print(f"⚡ CANDLE CLOSED - SCANNING NOW...")
                scan_start = time.time()
                
                # Get the exact close time we're looking for
                target_close_time = self.get_last_45m_close_time()
                
                # Process all coins with threading for speed
                threads = []
                for symbol in coins:
                    thread = threading.Thread(target=self.process_symbol_instant, args=(symbol, target_close_time))
                    threads.append(thread)
                    thread.start()
                
                # Wait for all threads to complete
                for thread in threads:
                    thread.join()
                
                # Print all signals found
                signal_count = 0
                while not self.signal_queue.empty():
                    signal = self.signal_queue.get()
                    self.print_instant_signal(signal)
                    signal_count += 1
                
                scan_duration = time.time() - scan_start
                
                if signal_count == 0:
                    print(f"✅ Scan completed in {scan_duration:.1f}s - No patterns detected")
                else:
                    print(f"🎯 Found {signal_count} signals in {scan_duration:.1f}s")
                
                print(f"⏳ Waiting for next 45m candle close...")
                
            except KeyboardInterrupt:
                print("\n⏹️ Detector stopped.")
                break
            except Exception as e:
                print(f"❌ Error: {e}")
                time.sleep(60)

def main():
    detector = Instant45MinDetector()
    coins = detector.get_valid_pairs()
    
    print("⚡ INSTANT 45-MINUTE PATTERN DETECTOR")
    print("🚀 Detects patterns within SECONDS of candle close")
    print("📊 45-minute timeframe")
    print("📍 Bullish at Lower Lows, Bearish at Higher Highs")
    print(f"🎯 Monitoring {len(coins)} top volume pairs")
    
    detector.wait_for_candle_close_and_scan(coins)

if __name__ == "__main__":
    main()
