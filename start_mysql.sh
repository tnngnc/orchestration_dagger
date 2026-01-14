#!/bin/bash
# Simple MySQL setup - just run this script

echo "Starting MySQL container..."
sudo docker run --name mysql-stock-data \
  -e MYSQL_ROOT_PASSWORD=rootpassword \
  -e MYSQL_DATABASE=stock_data \
  -e MYSQL_USER=dagster_user \
  -e MYSQL_PASSWORD=dagster_password \
  -p 3306:3306 \
  -d mysql:8.0

echo ""
echo "Waiting for MySQL to start (15 seconds)..."
sleep 15

echo ""
echo "Checking MySQL status..."
sudo docker ps | grep mysql-stock-data

echo ""
echo "✅ Done! MySQL is ready."
echo ""
echo "Next: Open http://localhost:3000 and materialize these assets:"
echo "  1. create_stock_prices_table"
echo "  2. load_aapl_to_mysql"
echo "  3. verify_aapl_data"
