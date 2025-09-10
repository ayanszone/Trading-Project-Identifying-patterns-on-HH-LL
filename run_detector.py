from crypto_pattern_detector import main

# Run the main detector
if __name__ == "__main__":
    print("🚀 Starting Crypto Pattern Detector...")
    print("This will monitor top 500 Coinbase coins for candlestick patterns")
    print("Press Ctrl+C to stop monitoring")
    print()
    
    try:
        main()
    except KeyboardInterrupt:
        print("\n👋 Detector stopped. Happy trading!")
