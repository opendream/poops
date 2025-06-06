import pandas as pd
from typing import Union, Any
from dagster import IOManager, io_manager, OutputContext, InputContext
from sqlalchemy import text
from ..resources.postgres_resource import PostgreSQLResource


class PostgreSQLIOManager(IOManager):
    """
    IO Manager for handling PostgreSQL database operations with pandas DataFrames.
    """
    
    def __init__(self, postgres_resource: PostgreSQLResource):
        self.postgres_resource = postgres_resource
    
    def handle_output(self, context: OutputContext, obj: pd.DataFrame) -> None:
        """
        Store a pandas DataFrame to PostgreSQL.
        
        Args:
            context: Dagster output context
            obj: pandas DataFrame to store
        """
        table_name = context.asset_key.path[-1] if context.asset_key else "temp_table"
        
        with self.postgres_resource.get_engine() as engine:
            # Use pandas to_sql for convenience
            obj.to_sql(
                name=table_name,
                con=engine,
                if_exists='replace',  # Replace existing table
                index=False,
                method='multi'  # Faster bulk insert
            )
            
            context.log.info(f"Stored {len(obj)} records to table '{table_name}'")
    
    def load_input(self, context: InputContext) -> pd.DataFrame:
        """
        Load a pandas DataFrame from PostgreSQL.
        
        Args:
            context: Dagster input context
            
        Returns:
            pandas DataFrame loaded from the database
        """
        table_name = context.asset_key.path[-1] if context.asset_key else context.upstream_output.asset_key.path[-1]
        
        with self.postgres_resource.get_engine() as engine:
            query = f"SELECT * FROM {table_name}"
            df = pd.read_sql(query, engine)
            
            context.log.info(f"Loaded {len(df)} records from table '{table_name}'")
            return df


class PostgreSQLQueryIOManager(IOManager):
    """
    IO Manager for handling custom SQL queries with PostgreSQL.
    """
    
    def __init__(self, postgres_resource: PostgreSQLResource):
        self.postgres_resource = postgres_resource
    
    def handle_output(self, context: OutputContext, obj: pd.DataFrame) -> None:
        """Store DataFrame using the regular PostgreSQL IO manager logic."""
        regular_manager = PostgreSQLIOManager(self.postgres_resource)
        regular_manager.handle_output(context, obj)
    
    def load_input(self, context: InputContext) -> pd.DataFrame:
        """Load DataFrame using the regular PostgreSQL IO manager logic."""
        regular_manager = PostgreSQLIOManager(self.postgres_resource)
        return regular_manager.load_input(context)
    
    def execute_query(self, query: str) -> pd.DataFrame:
        """
        Execute a custom SQL query and return results as DataFrame.
        
        Args:
            query: SQL query string
            
        Returns:
            pandas DataFrame with query results
        """
        with self.postgres_resource.get_engine() as engine:
            return pd.read_sql(query, engine)


@io_manager(required_resource_keys={"postgres"})
def postgres_io_manager(context) -> PostgreSQLIOManager:
    """
    IO manager factory for PostgreSQL operations.
    
    Returns:
        Configured PostgreSQL IO manager
    """
    return PostgreSQLIOManager(context.resources.postgres)


@io_manager(required_resource_keys={"postgres"})
def postgres_query_io_manager(context) -> PostgreSQLQueryIOManager:
    """
    IO manager factory for PostgreSQL query operations.
    
    Returns:
        Configured PostgreSQL query IO manager
    """
    return PostgreSQLQueryIOManager(context.resources.postgres)