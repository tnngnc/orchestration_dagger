#!/bin/bash

# Setup script for MySQL and AAPL data loading

echo "=== MySQL Setup for AAPL Historical Data ==="
echo ""

# Check if Docker is installed
if command -v docker &> /dev/null; then
    echo "✓ Docker is installed"
    USE_DOCKER=true
else
    echo "✗ Docker is not installed"
    USE_DOCKER=false
fi

# Ask user which method to use
echo ""
echo "Choose MySQL setup method:"
echo "1) Docker MySQL (Recommended - Easy setup)"
echo "2) Native MySQL Server (Requires manual installation)"
echo ""
read -p "Enter choice (1 or 2): " choice

if [ "$choice" == "1" ]; then
    if [ "$USE_DOCKER" == false ]; then
        echo "Docker is not installed. Please install Docker first:"
        echo "  sudo apt update"
        echo "  sudo apt install docker.io -y"
        echo "  sudo systemctl start docker"
        echo "  sudo usermod -aG docker \$USER"
        exit 1
    fi
    
    echo ""
    echo "Setting up MySQL with Docker..."
    
    # Check if container already exists
    if docker ps -a | grep -q mysql-stock-data; then
        echo "MySQL container already exists. Removing old container..."
        docker rm -f mysql-stock-data
    fi
    
    # Run MySQL container
    docker run --name mysql-stock-data \
      -e MYSQL_ROOT_PASSWORD=rootpassword \
      -e MYSQL_DATABASE=stock_data \
      -e MYSQL_USER=dagster_user \
      -e MYSQL_PASSWORD=dagster_password \
      -p 3306:3306 \
      -d mysql:8.0
    
    echo "Waiting for MySQL to start..."
    sleep 10
    
    # Verify MySQL is running
    if docker ps | grep -q mysql-stock-data; then
        echo "✓ MySQL container is running"
    else
        echo "✗ Failed to start MySQL container"
        exit 1
    fi
    
elif [ "$choice" == "2" ]; then
    echo ""
    echo "Please run these commands to install MySQL:"
    echo "  sudo apt update"
    echo "  sudo apt install mysql-server -y"
    echo "  sudo systemctl start mysql"
    echo "  sudo mysql_secure_installation"
    echo ""
    echo "Then create the database and user:"
    echo "  sudo mysql"
    echo "  CREATE DATABASE stock_data;"
    echo "  CREATE USER 'dagster_user'@'localhost' IDENTIFIED BY 'dagster_password';"
    echo "  GRANT ALL PRIVILEGES ON stock_data.* TO 'dagster_user'@'localhost';"
    echo "  FLUSH PRIVILEGES;"
    echo "  EXIT;"
    exit 0
else
    echo "Invalid choice"
    exit 1
fi

echo ""
echo "=== Installing Python Dependencies ==="

# Try to install Python dependencies
if command -v pip &> /dev/null; then
    pip install pymysql sqlalchemy python-dotenv
elif command -v pip3 &> /dev/null; then
    pip3 install --user pymysql sqlalchemy python-dotenv
else
    echo "Please install the following Python packages manually:"
    echo "  pymysql"
    echo "  sqlalchemy"
    echo "  python-dotenv"
fi

echo ""
echo "=== Setup Complete ==="
echo ""
echo "MySQL is running with the following credentials:"
echo "  Host: localhost"
echo "  Port: 3306"
echo "  Database: stock_data"
echo "  User: dagster_user"
echo "  Password: dagster_password"
echo ""
echo "Next steps:"
echo "1. Make sure Dagster is running: dagster dev"
echo "2. Open the Dagster UI at http://localhost:3000"
echo "3. Navigate to the Assets tab"
echo "4. Materialize the following assets in order:"
echo "   - create_stock_prices_table"
echo "   - load_aapl_to_mysql"
echo "   - verify_aapl_data"
echo ""
echo "To connect to MySQL:"
echo "  docker exec -it mysql-stock-data mysql -u dagster_user -pdagster_password stock_data"
