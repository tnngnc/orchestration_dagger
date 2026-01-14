"""
Dagster resources for managing external connections and configurations.
"""
from dagster import ConfigurableResource
from sqlalchemy import create_engine, Engine
from pydantic import Field


class MySQLResource(ConfigurableResource):
    """
    A Dagster resource for managing MySQL database connections.
    
    This resource provides connection pooling and proper resource management
    for MySQL database operations.
    """
    host: str = Field(description="MySQL host address")
    port: int = Field(default=3306, description="MySQL port")
    database: str = Field(description="Database name")
    user: str = Field(description="Database user")
    password: str = Field(description="Database password")
    
    def get_engine(self) -> Engine:
        """
        Create and return a SQLAlchemy engine for MySQL connections.
        
        Returns:
            Engine: SQLAlchemy engine configured for MySQL
        """
        connection_string = (
            f"mysql+pymysql://{self.user}:{self.password}"
            f"@{self.host}:{self.port}/{self.database}"
        )
        return create_engine(
            connection_string,
            pool_pre_ping=True,  # Verify connections before using
            pool_recycle=3600,   # Recycle connections after 1 hour
        )


class TastytradeResource(ConfigurableResource):
    """
    A Dagster resource for managing Tastytrade API credentials.
    
    This resource centralizes API credential management and provides
    a clean interface for creating Tastytrade sessions.
    """
    client_secret: str = Field(description="Tastytrade client secret")
    refresh_token: str = Field(description="Tastytrade refresh token")
    is_test: bool = Field(default=True, description="Use test environment")
    
    def get_session_config(self) -> dict:
        """
        Get session configuration dictionary.
        
        Returns:
            dict: Configuration for creating a Tastytrade session
        """
        return {
            "provider_secret": self.client_secret,
            "refresh_token": self.refresh_token,
            "is_test": self.is_test
        }
