import pandas as pd
import numpy as np
from crypto_pattern_detector import CandlestickPatternDetector

def test_patterns():
    """Test the pattern detection with sample data"""
    detector = CandlestickPatternDetector()
    
    # Create sample data for testing
    dates = pd.date_range(start='2024-01-01', periods=50, freq='H')
    
    # Sample OHLCV data
    np.random.seed(42)
    base_price = 100
    
    data = []
    for i, date in enumerate(dates):
        # Create some volatility
        change = np.random.normal(0, 2)
        base_price += change
        
        # Create OHLC with some patterns
        if i == 25:  # Create a hammer at position 25
            open_price = base_price
            high_price = base_price + 1
            low_price = base_price - 5  # Long lower shadow
            close_price = base_price + 0.5
        elif i == 35:  # Create a shooting star at position 35
            open_price = base_price
            low_price = base_price - 0.5
            high_price = base_price + 5  # Long upper shadow
            close_price = base_price - 0.3
        else:
            # Normal candle
            open_price = base_price
            high_price = base_price + abs(np.random.normal(0, 1))
            low_price = base_price - abs(np.random.normal(0, 1))
            close_price = base_price + np.random.normal(0, 1)
        
        data.append({
            'timestamp': date,
            'open': open_price,
            'high': high_price,
            'low': low_price,
            'close': close_price,
            'volume': np.random.uniform(1000, 10000)
        })
    
    df = pd.DataFrame(data)
    
    print("Testing pattern detection...")
    print(f"Data shape: {df.shape}")
    print(f"Date range: {df['timestamp'].min()} to {df['timestamp'].max()}")
    
    # Test pattern detection
    signals = detector.detect_patterns('TEST-USD', df)
    
    print(f"\nFound {len(signals)} signals:")
    for signal in signals:
        print(f"- {signal['pattern']} ({signal['type']}) at {signal['location']}")
    
    # Test individual pattern functions
    print("\nTesting individual pattern functions:")
    
    # Test hammer detection
    hammer_row = df.iloc[25]
    is_hammer = detector.is_hammer(hammer_row)
    print(f"Hammer detection at row 25: {is_hammer}")
    
    # Test shooting star detection
    star_row = df.iloc[35]
    is_star = detector.is_shooting_star(star_row)
    print(f"Shooting star detection at row 35: {is_star}")
    
    return df, signals

if __name__ == "__main__":
    test_patterns()
