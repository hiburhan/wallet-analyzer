#!/bin/bash
echo "=== wallet-analyzer installer ==="

# Check Python
python3 --version || { echo "Python3 not found. Run: apt install python3 python3-pip -y"; exit 1; }

# Install dependencies
echo "Installing dependencies..."
pip install requests redis orjson networkx psycopg2-binary --break-system-packages

# Check env vars
echo ""
echo "=== Setup API Keys ==="
echo "Add these to your ~/.bashrc:"
echo ""
echo "  export HELIUS_API_KEY=\"your_key_here\""
echo "  export ANTHROPIC_API_KEY=\"your_key_here\""
echo ""
echo "Then run: source ~/.bashrc"
echo ""
echo "=== Test ==="
echo "  python3 cli.py --help"
