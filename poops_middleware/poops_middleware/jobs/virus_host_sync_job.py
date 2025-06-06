import pandas as pd
import requests
from io import StringIO
from datetime import datetime
from dagster import job, op, OpExecutionContext, In, Out, Nothing
from sqlalchemy import text
from ..resources.postgres_resource import PostgreSQLResource
from ..models.virus_host import VirusHostRaw, Base


@op(
    description="Download virus-host database from external source",
    out={"virus_host_dataframe": Out(pd.DataFrame)},
)
def download_virus_host_data(context: OpExecutionContext) -> pd.DataFrame:
    """
    Download the latest virus-host database from virushostdb.
    
    Returns:
        DataFrame containing the downloaded data
    """
    url = "https://www.genome.jp/ftp/db/virushostdb/virushostdb.daily.tsv"
    
    context.log.info(f"Downloading virus-host database from {url}")
    
    try:
        response = requests.get(url, timeout=300)  # 5 minute timeout
        response.raise_for_status()
        
        # Debug: Log response details
        context.log.info(f"Response status: {response.status_code}")
        context.log.info(f"Response content length: {len(response.text)}")
        context.log.info(f"First 500 characters: {response.text[:500]}")
        
        # Check if response is empty or too small
        if len(response.text.strip()) < 100:
            raise ValueError(f"Downloaded content is too small ({len(response.text)} chars). Possible download issue.")
        
        # Try to read TSV data
        try:
            df = pd.read_csv(StringIO(response.text), sep='\t', low_memory=False)
        except pd.errors.EmptyDataError:
            # Try with different encoding or separator
            context.log.warning("Failed with tab separator, trying comma separator")
            df = pd.read_csv(StringIO(response.text), sep=',', low_memory=False)
        
        if df.empty:
            raise ValueError("Downloaded DataFrame is empty")
        
        context.log.info(f"Successfully downloaded {len(df)} records")
        context.log.info(f"Original columns: {df.columns.tolist()}")
        
        # Clean column names (replace spaces with underscores)
        df.columns = df.columns.str.replace(' ', '_').str.lower()
        context.log.info(f"Cleaned columns: {df.columns.tolist()}")
        
        return df
        
    except Exception as e:
        context.log.error(f"Failed to download virus-host data: {str(e)}")
        raise


@op(
    description="Create database tables if they don't exist",
    ins={"start": In(Nothing)},
    out={"tables_ready": Out(Nothing)},
    required_resource_keys={"postgres"}
)
def create_database_tables(context: OpExecutionContext) -> Nothing:
    """
    Create the virus_host_raw table if it doesn't exist.
    """
    postgres_resource: PostgreSQLResource = context.resources.postgres
    
    try:
        engine = postgres_resource.get_engine()
        # Create tables using SQLAlchemy
        Base.metadata.create_all(engine)
        context.log.info("Database tables created successfully")
        engine.dispose()
            
    except Exception as e:
        context.log.error(f"Failed to create database tables: {str(e)}")
        raise


@op(
    description="Load virus-host data into PostgreSQL database",
    ins={
        "virus_host_dataframe": In(pd.DataFrame),
        "tables_ready": In(Nothing)
    },
    out={"sync_complete": Out(Nothing)},
    required_resource_keys={"postgres"}
)
def load_data_to_postgres(
    context: OpExecutionContext,
    virus_host_dataframe: pd.DataFrame
) -> Nothing:
    """
    Load the downloaded virus-host data into PostgreSQL.
    
    Args:
        virus_host_dataframe: DataFrame containing virus-host data
    """
    postgres_resource: PostgreSQLResource = context.resources.postgres
    
    try:
        # Prepare the data
        df = virus_host_dataframe.copy()
        
        # Map columns to match our database schema
        column_mapping = {
            'virus_tax_id': 'virus_tax_id',
            'virus_name': 'virus_name',
            'virus_lineage': 'virus_lineage',
            'refseq_id': 'refseq_id',
            'kegg_genome': 'kegg_genome',
            'kegg_disease': 'kegg_disease',
            'disease': 'disease',
            'host_tax_id': 'host_tax_id',
            'host_name': 'host_name',
            'host_lineage': 'host_lineage',
            'pmid': 'pmid',
            'evidence': 'evidence',
            'sample_type': 'sample_type',
            'source_organism': 'source_organism'
        }
        
        # Select and rename columns that exist
        available_columns = {k: v for k, v in column_mapping.items() if k in df.columns}
        df = df[list(available_columns.keys())].rename(columns=available_columns)
        
        # Add timestamp columns
        current_time = datetime.now()
        df['created_at'] = current_time
        df['updated_at'] = current_time
        
        # Clean the data
        df = df.fillna('')  # Replace NaN with empty strings
        
        engine = postgres_resource.get_engine()
        try:
            # Clear existing data and insert new data
            context.log.info("Clearing existing virus-host data...")
            with engine.connect() as conn:
                conn.execute(text("TRUNCATE TABLE virus_host_raw"))
                conn.commit()
            
            # Insert new data
            context.log.info(f"Inserting {len(df)} records into database...")
            df.to_sql(
                'virus_host_raw',
                engine,
                if_exists='append',
                index=False,
                method='multi',
                chunksize=1000
            )
            
            context.log.info("Data sync completed successfully")
        finally:
            engine.dispose()
            
    except Exception as e:
        context.log.error(f"Failed to load data to PostgreSQL: {str(e)}")
        raise


@op(
    description="Validate the synced data",
    ins={"sync_complete": In(Nothing)},
    required_resource_keys={"postgres"}
)
def validate_synced_data(context: OpExecutionContext) -> None:
    """
    Validate that the data was synced correctly.
    """
    postgres_resource: PostgreSQLResource = context.resources.postgres
    
    try:
        engine = postgres_resource.get_engine()
        try:
            with engine.connect() as conn:
                # Count total records
                result = conn.execute(text("SELECT COUNT(*) FROM virus_host_raw"))
                total_count = result.fetchone()[0]
                
                # Count unique viruses and hosts
                virus_result = conn.execute(text("SELECT COUNT(DISTINCT virus_tax_id) FROM virus_host_raw WHERE virus_tax_id IS NOT NULL AND virus_tax_id != ''"))
                unique_viruses = virus_result.fetchone()[0]
                
                host_result = conn.execute(text("SELECT COUNT(DISTINCT host_tax_id) FROM virus_host_raw WHERE host_tax_id IS NOT NULL AND host_tax_id != ''"))
                unique_hosts = host_result.fetchone()[0]
                
                context.log.info(f"Data validation completed:")
                context.log.info(f"  Total records: {total_count}")
                context.log.info(f"  Unique viruses: {unique_viruses}")
                context.log.info(f"  Unique hosts: {unique_hosts}")
                
                if total_count == 0:
                    raise ValueError("No data found in virus_host_raw table after sync")
        finally:
            engine.dispose()
                
    except Exception as e:
        context.log.error(f"Data validation failed: {str(e)}")
        raise


@job(
    description="Sync virus-host database from external source to PostgreSQL"
)
def virus_host_sync_job():
    """
    Job to download and sync virus-host database data.
    
    This job should be run periodically (daily/weekly) to keep the
    local database in sync with the external virushostdb source.
    """
    # Download data
    virus_host_df = download_virus_host_data()
    
    # Create tables
    tables_ready = create_database_tables()
    
    # Load data
    sync_complete = load_data_to_postgres(virus_host_df, tables_ready)
    
    # Validate
    validate_synced_data(sync_complete)