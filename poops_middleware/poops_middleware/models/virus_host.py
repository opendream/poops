from datetime import datetime
from sqlalchemy import Column, Integer, String, Text, DateTime, Index
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.sql import func

Base = declarative_base()


class VirusHostRaw(Base):
    """
    Raw virus-host database table model.
    
    This table stores the complete virus-host association data
    downloaded from the virushostdb source.
    """
    __tablename__ = "virus_host_raw"
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    virus_tax_id = Column(String(50), nullable=True, index=True)
    virus_name = Column(Text, nullable=True)
    virus_lineage = Column(Text, nullable=True)
    refseq_id = Column(Text, nullable=True)
    kegg_genome = Column(String(50), nullable=True)
    kegg_disease = Column(String(50), nullable=True)
    disease = Column(Text, nullable=True)
    host_tax_id = Column(String(50), nullable=True, index=True)
    host_name = Column(Text, nullable=True)
    host_lineage = Column(Text, nullable=True)
    pmid = Column(Text, nullable=True)
    evidence = Column(Text, nullable=True)
    sample_type = Column(Text, nullable=True)
    source_organism = Column(Text, nullable=True)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)
    
    # Additional indexes for performance
    __table_args__ = (
        Index('idx_virus_host_combination', 'virus_tax_id', 'host_tax_id'),
        Index('idx_virus_name', 'virus_name'),
        Index('idx_host_name', 'host_name'),
    )
    
    def __repr__(self):
        return f"<VirusHostRaw(id={self.id}, virus_name='{self.virus_name}', host_name='{self.host_name}')>"


# SQL DDL for creating the table (for reference/migration purposes)
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS virus_host_raw (
    id SERIAL PRIMARY KEY,
    virus_tax_id VARCHAR(50),
    virus_name TEXT,
    virus_lineage TEXT,
    refseq_id TEXT,
    kegg_genome VARCHAR(50),
    kegg_disease VARCHAR(50),
    disease TEXT,
    host_tax_id VARCHAR(50),
    host_name TEXT,
    host_lineage TEXT,
    pmid TEXT,
    evidence TEXT,
    sample_type TEXT,
    source_organism TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_virus_tax_id ON virus_host_raw(virus_tax_id);
CREATE INDEX IF NOT EXISTS idx_host_tax_id ON virus_host_raw(host_tax_id);
CREATE INDEX IF NOT EXISTS idx_virus_host_combination ON virus_host_raw(virus_tax_id, host_tax_id);
CREATE INDEX IF NOT EXISTS idx_virus_name ON virus_host_raw(virus_name);
CREATE INDEX IF NOT EXISTS idx_host_name ON virus_host_raw(host_name);
"""