#!/bin/bash
echo "Setting up environment..."
curl -fsSL https://rclone.org/install.sh | sudo bash
pip install -r requirements.txt
echo "Setup complete!"
