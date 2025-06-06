import os
from contextlib import contextmanager
from typing import Iterator
from sqlalchemy import create_engine, Engine
from sqlalchemy.orm import sessionmaker, Session
from dagster import ConfigurableResource, resource


class PostgreSQLResource(ConfigurableResource):
    """PostgreSQL database resource for Dagster."""
    
    host: str = os.getenv("POSTGRES_HOST", "localhost")
    port: int = int(os.getenv("POSTGRES_PORT", "5432"))
    database: str = os.getenv("POSTGRES_DB", "poops")
    username: str = os.getenv("POSTGRES_USER", "postgres")
    password: str = os.getenv("POSTGRES_PASSWORD", "")
    
    @property
    def connection_string(self) -> str:
        """Get the PostgreSQL connection string."""
        return f"postgresql://{self.username}:{self.password}@{self.host}:{self.port}/{self.database}"
    
    def get_engine(self) -> Engine:
        """Create and return a SQLAlchemy engine."""
        return create_engine(self.connection_string)
    
    @contextmanager
    def get_connection(self) -> Iterator:
        """Get a database connection context manager."""
        engine = self.get_engine()
        connection = engine.connect()
        try:
            yield connection
        finally:
            connection.close()
    
    @contextmanager
    def get_session(self) -> Iterator[Session]:
        """Get a database session context manager."""
        engine = self.get_engine()
        SessionLocal = sessionmaker(bind=engine)
        session = SessionLocal()
        try:
            yield session
        finally:
            session.close()


@resource(
    config_schema={
        "host": str,
        "port": int,
        "database": str,
        "username": str,
        "password": str,
    }
)
def postgres_resource(context):
    """Legacy resource definition for backwards compatibility."""
    return PostgreSQLResource(
        host=context.resource_config["host"],
        port=context.resource_config["port"],
        database=context.resource_config["database"],
        username=context.resource_config["username"],
        password=context.resource_config["password"],
    )