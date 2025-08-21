"""
Common contaminants and phages in metagenomic experiments.

This module uses two approaches for identifying contaminants:
1. NCBI taxonomy lineage data (comprehensive but requires large database download)
2. Lightweight built-in lists (faster, no download required)

The implementation can use taxid-based identification from the CZID versioned lineage database:
https://czid-public-references.s3.us-west-2.amazonaws.com/ncbi-indexes-prod/2024-02-06/index-generation-2/versioned-taxid-lineages.csv.gz

Or it can use built-in lists of common contaminants (set USE_LIGHTWEIGHT_MODE=true)
"""
import os
import gzip
import csv
import logging
import pickle
import hashlib
import time
from pathlib import Path
from typing import Dict, Set, Optional, Union, Any, Tuple, List

# Simple fallback logger for when not running in Dagster context
logger = logging.getLogger(__name__)

# Check if lightweight mode is enabled (no database download)
# Use either USE_LIGHTWEIGHT_MODE or USE_BASIC_PHAGE_FILTERING environment variables
USE_LIGHTWEIGHT_MODE = (
    os.environ.get("USE_BASIC_PHAGE_FILTERING", "false").lower() == "true"
)

# Common lab contaminant bacteria - these are frequently found in reagents and lab environments
CONTAMINANT_GENERA = [
    "Cutibacterium", "Propionibacterium",  # Common skin bacteria
]

# Specific taxonomy IDs for known contaminants
COMMON_CONTAMINANT_TAXA = {
    562: "Escherichia coli",        # Common lab strain
}

# Common lab phage taxonomy IDs
LAB_PHAGE_TAXIDS = [
    10847,  # Enterobacteria phage T4
    10699,  # Enterobacteria phage lambda
    12175,  # Enterobacteria phage M13
    10756,  # Enterobacteria phage T7
    10665,  # Escherichia phage T5
    10744,  # Enterobacteria phage T3
    10870,  # Escherichia virus T2
    10760,  # Enterobacteria phage P2
    10731,  # Enterobacteria phage P1
    10798,  # PhiX174
    12380,  # Enterobacteria phage P22
    10661,  # Enterobacteria phage phi80
    28883,  # Enterobacteria phage T1
    2832643, # Caudoviricetes sp.
    38018,   # Bacteriophage sp. 
    2960088, # Crassvirales sp.
    2748378, # Cressdnaviricota sp.
    2809572, # Mitoviridae sp.

]

# Common lab phage name patterns
LAB_PHAGE_PATTERNS = [
    'lambda phage', 't4 phage', 'm13 phage', 't7 phage', 't5 phage',
    't3 phage', 't2 phage', 'p2 phage', 'p1 phage', 'phi', 'phix', 
    'phix174', 'enterobacteria phage', 'bacteriophage sp',
    'phage lambda', 'phage t4', 'phage m13', 'phage t7', 'phage t5'
]

# Keywords used to identify phages in general (not just lab phages)
PHAGE_KEYWORDS = [
    'phage', 'bacteriophage', 'bacteriovirus', 'cyanophage', 'mycophage', 'prophage'
]

# Common phage family taxonomy IDs
PHAGE_FAMILIES_TAXIDS = [
    10699,  # Siphoviridae
    10744,  # Podoviridae
    10662,  # Myoviridae
    10841,  # Tectiviridae
    10860,  # Leviviridae
    10877,  # Microviridae
    10880,  # Corticoviridae
    10881,  # Cystoviridae
    10886,  # Inoviridae
]

# Alias for backward compatibility
PHAGE_TAXIDS = LAB_PHAGE_TAXIDS


def is_lab_specific_phage(taxon_name: str, taxid: Optional[int] = None) -> bool:
    """
    Check if a taxon is specifically a laboratory phage that should be filtered.
    
    This uses pattern matching on common lab phage names like lambda, T4, PhiX, etc.
    
    Args:
        taxon_name: Scientific name of the organism
        taxid: Optional taxonomy ID for more precise checking
        
    Returns:
        True if the taxon is a lab phage, False otherwise
    """
    # Return false if no name provided
    if not taxon_name:
        return False
        
    # Check taxid against known lab phages
    if taxid:
        try:
            taxid_int = int(taxid)
            if taxid_int in LAB_PHAGE_TAXIDS:
                return True
        except (ValueError, TypeError):
            pass
    
    # Convert name to lowercase for case-insensitive checking
    taxon_name_lower = taxon_name.lower()
    
    # Check for specific lab phage patterns
    for lab_phage in LAB_PHAGE_PATTERNS:
        if lab_phage in taxon_name_lower:
            return True
            
    # Check if it's a PhiX control (common in Illumina sequencing)
    if 'phix174' in taxon_name_lower or 'phi x 174' in taxon_name_lower:
        return True
            
    return False


def check_is_phage(taxid: int, taxon_name: str = None, lineage: dict = None, context=None) -> bool:
    """
    Check if a taxon is a phage based primarily on database information.
    
    Args:
        taxid: The taxonomy ID to check
        taxon_name: Scientific name of the organism (optional)
        lineage: Optional lineage dictionary with additional taxonomic information
        context: Optional Dagster execution context for logging
        
    Returns:
        Boolean indicating whether this is a phage
    """
    global _taxid_db
    
    # In lightweight mode, use specific checks for phages
    if USE_LIGHTWEIGHT_MODE:
        # Check taxid against known lab phage taxids
        if taxid:
            try:
                taxid_int = int(taxid)
                if taxid_int in LAB_PHAGE_TAXIDS:
                    return True
            except (ValueError, TypeError):
                pass
        
        # Check name for phage patterns
        if taxon_name:
            taxon_name_lower = taxon_name.lower()
            # Check for phage indicators in name
            if 'phage' in taxon_name_lower or 'virus' in taxon_name_lower:
                return True
                
            # Check for specific lab phage patterns
            for pattern in LAB_PHAGE_PATTERNS:
                if pattern in taxon_name_lower:
                    return True
                    
        return False
    
    # Regular mode - check using taxid first (most reliable)
    if taxid:
        try:
            taxid_int = int(taxid)
            # Use the database to check if it's a phage
            _, is_phage, _ = _taxid_db.get_taxon_info(taxid_int)
            if is_phage:
                return True
                
            # If we have lineage information, check the family
            if lineage and isinstance(lineage, dict):
                family_taxid = lineage.get('family_taxid')
                if family_taxid:
                    try:
                        family_taxid_int = int(family_taxid)
                        family_info = _taxid_db.get_taxon_info(family_taxid_int)
                        if family_info and family_info[1]:  # is_phage from family
                            return True
                    except (ValueError, TypeError):
                        pass
        except (ValueError, TypeError):
            pass
    
    # If no taxid found or it's not in the database, use minimal string detection for common phages
    if taxon_name:
        name_lower = taxon_name.lower()
        # Only check for obvious phage/virus indicators as a last resort
        if 'phage' in name_lower:
            return True
            
    return False


class TaxidDatabase:
    """
    Singleton class to load and manage the NCBI taxonomy database.
    
    This class caches the taxonomic lineage data for efficient lookups,
    only loading the database once per process.
    
    This class supports two modes:
    - Normal mode: Uses the full NCBI taxonomy database (default)
    - Lightweight mode: Uses hardcoded lists for faster operation (USE_LIGHTWEIGHT_MODE=true)
    
    Usage:
        1. Set the database path via environment variable:
           TAXID_LINEAGE_DB=/path/to/versioned-taxid-lineages.csv.gz
           
        2. The database will be loaded automatically when needed
        
        3. To manually reload the database:
           from ..resources.common_contaminants import reload_taxid_database
           reload_taxid_database("/path/to/custom/database.csv.gz")
        
        4. For Dagster asset functions, pass the context for proper logging:
           is_known_contaminant(taxid, taxon_name, context=context)
           
        5. To use lightweight mode (no database download):
           export USE_LIGHTWEIGHT_MODE=true
           
    Database Format:
        The expected format is a gzipped CSV with at least these columns:
        - taxid: NCBI taxonomy ID
        - tax_name: Scientific name of the organism
        - is_phage: Boolean indicator (true/false) for phage classification
        - *_name, *_taxid: Taxonomic lineage columns for each level
          (species, genus, family, order, class, phylum, kingdom, superkingdom)
    """
    _instance = None
    _database_loaded = False
    _taxid_to_info = {}  # Maps taxid to (name, is_phage, lineage_dict)
    
    # Default locations for the lineage database (checked in order)
    DEFAULT_DB_PATHS = [
        os.environ.get('TAXID_LINEAGE_DB', ''),  # First check environment variable
        str(Path.home() / '.cache' / 'taxid_lineages' / 'versioned-taxid-lineages.csv.gz'),  # User home persistent cache
        '/tmp/taxid_lineages/versioned-taxid-lineages.csv.gz',  # Check temp location from curl download
        '/mnt/data/reference_databases/ncbi/versioned-taxid-lineages.csv.gz'  # Default production location
    ]
    
    @classmethod
    def get_default_db_path(cls):
        """Find the first available database file from the default locations."""
        for path in cls.DEFAULT_DB_PATHS:
            if path and os.path.exists(path):
                return path
        return cls.DEFAULT_DB_PATHS[-1]  # Return the last path even if it doesn't exist
    
    def __new__(cls, db_path=None):
        if cls._instance is None:
            cls._instance = super(TaxidDatabase, cls).__new__(cls)
        return cls._instance
    
    def __init__(self, db_path=None):
        if not self._database_loaded:
            if USE_LIGHTWEIGHT_MODE:
                self._load_lightweight_database()
            else:
                self._load_database(db_path or self.get_default_db_path())
    
    def _load_lightweight_database(self, context=None):
        """
        Load a lightweight version of the database using hardcoded lists.
        This avoids downloading and processing the large NCBI database.
        
        Args:
            context: Optional Dagster execution context for logging
        """
        log = context.log if context else logger
        log.info("Using lightweight contaminant detection (no database download)")
        
        # Initialize an empty database
        self._taxid_to_info = {}
        
        # Add common contaminant taxa
        for taxid, name in COMMON_CONTAMINANT_TAXA.items():
            self._taxid_to_info[taxid] = (name, False, {})
            
        # Add lab phage taxa
        for taxid in LAB_PHAGE_TAXIDS:
            self._taxid_to_info[taxid] = (f"Lab phage (taxid: {taxid})", True, {})
            
        log.info(f"Initialized lightweight database with {len(self._taxid_to_info)} entries")
        self._database_loaded = True
    
    def _get_pickle_path(self, db_path: str) -> str:
        """
        Get the path to the pickle file for the given database file.
        
        Args:
            db_path: Path to the original database file
            
        Returns:
            Path to the corresponding pickle file
        """
        # Create a hash of the database file path to use in the pickle filename
        db_hash = hashlib.md5(db_path.encode()).hexdigest()
        
        # Create the pickle path in the user's cache directory
        cache_dir = Path.home() / '.cache' / 'taxid_lineages'
        cache_dir.mkdir(parents=True, exist_ok=True)
        
        return str(cache_dir / f"taxid_db_{db_hash}.pickle")
    
    def _load_database(self, db_path: str, context=None):
        """
        Load the taxonomic lineage database from a CSV file or cached pickle.
        
        Args:
            db_path: Path to the database file
            context: Optional Dagster execution context for logging
        """
        log = context.log if context else logger
        
        # Check if the file exists
        if not os.path.exists(db_path):
            msg = f"WARNING: Taxonomy database not found at {db_path}. Contaminant detection will be limited."
            help_msg1 = "Set TAXID_LINEAGE_DB environment variable to specify the database location."
            help_msg2 = "Download command: curl -s https://czid-public-references.s3.us-west-2.amazonaws.com/ncbi-indexes-prod/2024-02-06/index-generation-2/versioned-taxid-lineages.csv.gz -o ~/.cache/taxid_lineages/versioned-taxid-lineages.csv.gz"
            
            log.warning(msg)
            log.info(help_msg1)
            log.info(help_msg2)
                
            self._database_loaded = True  # Mark as loaded to prevent repeated attempts
            return
        
        # Try to load from pickle first for performance
        pickle_path = self._get_pickle_path(db_path)
        
        # Check if pickle exists and is newer than the source file
        if os.path.exists(pickle_path):
            db_mtime = os.path.getmtime(db_path)
            pickle_mtime = os.path.getmtime(pickle_path)
            
            if pickle_mtime > db_mtime:
                try:
                    log.info(f"Loading cached taxonomy database from {pickle_path}")
                    start_time = time.time()
                    
                    with open(pickle_path, 'rb') as f:
                        self._taxid_to_info = pickle.load(f)
                    
                    self._database_loaded = True
                    log.info(f"Loaded {len(self._taxid_to_info)} taxonomy entries from cache in {time.time() - start_time:.2f} seconds")
                    return
                except Exception as e:
                    log.warning(f"Failed to load cached taxonomy database: {str(e)}")
                    # Continue to load from source file
        
        # If we get here, we need to load from the source file
        log.info(f"Loading taxonomy database from {db_path}")
        start_time = time.time()
        
        try:
            # Open the gzipped database file
            with gzip.open(db_path, 'rt') as file:
                reader = csv.reader(file)
                header = next(reader)  # Get the header row
                
                # Find column indexes
                taxid_idx = header.index('taxid')
                tax_name_idx = header.index('tax_name')
                is_phage_idx = header.index('is_phage')
                
                # Find lineage column indexes
                lineage_cols = {}
                for level in ['species', 'genus', 'family', 'order', 'class', 'phylum', 'kingdom', 'superkingdom']:
                    try:
                        name_idx = header.index(f'{level}_name')
                        taxid_idx_level = header.index(f'{level}_taxid')
                        lineage_cols[level] = (name_idx, taxid_idx_level)
                    except ValueError:
                        log.warning(f"Column {level}_name or {level}_taxid not found in taxonomy database")
                
                # Load data row by row
                count = 0
                for row in reader:
                    if len(row) <= max(taxid_idx, tax_name_idx, is_phage_idx):
                        continue  # Skip incomplete rows
                    
                    try:
                        taxid = int(row[taxid_idx])
                        name = row[tax_name_idx]
                        is_phage = row[is_phage_idx].lower() == 'true'
                        
                        # Build lineage dictionary
                        lineage = {}
                        for level, (name_idx, taxid_idx_level) in lineage_cols.items():
                            if len(row) > max(name_idx, taxid_idx_level):
                                lineage[f'{level}_name'] = row[name_idx]
                                try:
                                    lineage[f'{level}_taxid'] = int(row[taxid_idx_level]) if row[taxid_idx_level] else None
                                except ValueError:
                                    lineage[f'{level}_taxid'] = None
                        
                        # Store in our database
                        self._taxid_to_info[taxid] = (name, is_phage, lineage)
                        count += 1
                        
                    except (ValueError, IndexError) as e:
                        continue  # Skip problematic rows
                
                # Log the completion
                log.info(f"Loaded {count} taxonomy entries in {time.time() - start_time:.2f} seconds")
                
                # Save to pickle for future use
                try:
                    log.info(f"Caching taxonomy database to {pickle_path}")
                    with open(pickle_path, 'wb') as f:
                        pickle.dump(self._taxid_to_info, f, protocol=pickle.HIGHEST_PROTOCOL)
                    log.info(f"Cache saved successfully")
                except Exception as e:
                    log.warning(f"Failed to cache taxonomy database: {str(e)}")
                
                self._database_loaded = True
                
        except Exception as e:
            # Log the error
            log.error(f"Error loading taxonomy database: {str(e)}")
                
            # Continue without the database - will use other detection methods
            self._database_loaded = True  # Mark as loaded to prevent repeated attempts
    
    def get_taxon_info(self, taxid: Union[int, str]) -> Tuple[Optional[str], bool, Optional[Dict]]:
        """
        Get information about a taxon from its taxonomy ID.
        
        Args:
            taxid: The NCBI taxonomy ID
            
        Returns:
            Tuple of (name, is_phage, lineage_dict)
        """
        try:
            taxid = int(taxid)
        except (ValueError, TypeError):
            return None, False, None
            
        return self._taxid_to_info.get(taxid, (None, False, None))
    
    def is_phage(self, taxid: Union[int, str]) -> bool:
        """Check if a taxon is a phage based on its taxonomy ID."""
        _, is_phage, _ = self.get_taxon_info(taxid)
        return is_phage
    
    def is_contaminant(self, taxid: Union[int, str]) -> bool:
        """Check if a taxon is a known contaminant based on its taxonomy ID."""
        try:
            taxid = int(taxid)
        except (ValueError, TypeError):
            return False
            
        # Check against known contaminant taxids
        if taxid in COMMON_CONTAMINANT_TAXA:
            return True
            
        # If we have lineage information, check the genus
        name, _, lineage = self.get_taxon_info(taxid)
        if lineage:
            genus_name = lineage.get('genus_name', '').lower()
            if genus_name and any(genus in genus_name for genus in CONTAMINANT_GENERA):
                return True
                
        return False


# Create a global instance of the database
_taxid_db = TaxidDatabase()


def is_known_contaminant(taxid: Union[int, str] = None, taxon_name: str = None, lineage: dict = None, context=None) -> bool:
    """
    Check if a taxon is a known laboratory or common environmental contaminant.
    
    This function uses the following strategies:
    1. Check taxid against the database (most reliable)
    2. Check taxid against hardcoded known contaminant IDs
    3. Check if it's a lab phage using name and taxonomic information
    4. Check name against common contaminant patterns
    
    Args:
        taxid: The NCBI taxonomy ID (preferred method for checking)
        taxon_name: Scientific name of the organism (fallback method)
        lineage: Optional lineage dictionary with additional taxonomic information
        context: Optional Dagster execution context for logging
        
    Returns:
        True if the taxon is a known contaminant, False otherwise
    """
    global _taxid_db
    
    # First try to check by taxid (most reliable)
    if taxid:
        try:
            taxid_int = int(taxid)
            # Direct check against known contaminant taxids
            if taxid_int in COMMON_CONTAMINANT_TAXA:
                return True
                
            # Check using the database
            if _taxid_db.is_contaminant(taxid_int):
                return True
                
            # Check if it's a lab phage via database
            name, is_phage, db_lineage = _taxid_db.get_taxon_info(taxid_int)
            if is_phage and is_lab_specific_phage(name or taxon_name):
                return True
                
        except (ValueError, TypeError):
            pass
    
    # Check if it's a phage using multiple detection methods
    if check_is_phage(taxid, taxon_name, lineage):
        # Only filter if it's specifically a lab phage
        if is_lab_specific_phage(taxon_name):
            return True
        # Don't filter all viruses/phages
        return False
    
    # Fallback to name-based checking
    if taxon_name:
        taxon_name_lower = taxon_name.lower()
        
        # Check against known contaminant names
        for contaminant_name in COMMON_CONTAMINANT_TAXA.values():
            if contaminant_name.lower() in taxon_name_lower:
                return True
        
        # Check for contaminant genera with precise matching
        for genus in CONTAMINANT_GENERA:
            genus_lower = genus.lower()
            if (f" {genus_lower} " in f" {taxon_name_lower} " or 
                taxon_name_lower.startswith(f"{genus_lower} ") or
                taxon_name_lower == genus_lower):
                return True
    
    return False


def filter_contaminants_from_dataframe(df, taxid_col='taxid', name_col='name', lineage_col=None, context=None):
    """
    Filter out contaminants from a pandas DataFrame.
    
    Args:
        df: pandas DataFrame containing taxonomic data
        taxid_col: Column name for taxonomy IDs
        name_col: Column name for taxon names
        lineage_col: Column name for lineage information (optional)
        context: Optional Dagster execution context for logging
        
    Returns:
        Filtered DataFrame with contaminants removed
    """
    if df.empty:
        return df
    
    # Create a copy to avoid modifying the original
    filtered_df = df.copy()
    
    # Add a column to track contaminants
    filtered_df['is_contaminant'] = False
    
    # Process each row
    for idx, row in filtered_df.iterrows():
        taxid = row.get(taxid_col)
        name = row.get(name_col)
        lineage = row.get(lineage_col) if lineage_col and lineage_col in row else None
        
        if is_known_contaminant(taxid, name, lineage, context=context):
            filtered_df.at[idx, 'is_contaminant'] = True
    
    # Filter out contaminants
    return filtered_df[~filtered_df['is_contaminant']].drop(columns=['is_contaminant'])


def get_contaminants_from_dataframe(df, taxid_col='taxid', name_col='name', lineage_col=None, context=None):
    """
    Identify contaminants in a pandas DataFrame without filtering them.
    
    Args:
        df: pandas DataFrame containing taxonomic data
        taxid_col: Column name for taxonomy IDs
        name_col: Column name for taxon names
        lineage_col: Column name for lineage information (optional)
        context: Optional Dagster execution context for logging
        
    Returns:
        Original DataFrame with an additional is_contaminant column
    """
    if df.empty:
        return df
    
    # Create a copy to avoid modifying the original
    result_df = df.copy()
    
    # Add a column to track contaminants
    result_df['is_contaminant'] = False
    
    # Process each row
    for idx, row in result_df.iterrows():
        taxid = row.get(taxid_col)
        name = row.get(name_col)
        lineage = row.get(lineage_col) if lineage_col and lineage_col in row else None
        
        if is_known_contaminant(taxid, name, lineage, context=context):
            result_df.at[idx, 'is_contaminant'] = True
    
    return result_df


def download_taxid_database(target_path=None, context=None):
    """
    Download the taxonomy database to the specified path or default cache location.
    
    Args:
        target_path: Path where to save the database (optional)
        context: Optional Dagster execution context for logging
        
    Returns:
        Path to the downloaded database file
    """
    import subprocess
    import urllib.request
    
    log = context.log if context else logger
    
    # If no target path specified, use the cache directory
    if not target_path:
        cache_dir = Path.home() / '.cache' / 'taxid_lineages'
        cache_dir.mkdir(parents=True, exist_ok=True)
        target_path = str(cache_dir / 'versioned-taxid-lineages.csv.gz')
    
    # Ensure the target directory exists
    Path(target_path).parent.mkdir(parents=True, exist_ok=True)
    
    db_url = "https://czid-public-references.s3.us-west-2.amazonaws.com/ncbi-indexes-prod/2024-02-06/index-generation-2/versioned-taxid-lineages.csv.gz"
    
    log.info(f"Downloading taxonomy database from {db_url}")
    log.info(f"Saving to {target_path}")
    
    try:
        # Use urllib to download with progress reporting
        def report_progress(block_num, block_size, total_size):
            downloaded = block_num * block_size
            percent = int(downloaded * 100 / total_size) if total_size > 0 else 0
            if block_num % 100 == 0:  # Report every 100 blocks
                log.info(f"Downloaded: {downloaded/1024/1024:.1f} MB / {total_size/1024/1024:.1f} MB ({percent}%)")
        
        urllib.request.urlretrieve(db_url, target_path, reporthook=report_progress)
        log.info(f"Download complete: {target_path}")
        
        return target_path
    except Exception as e:
        log.error(f"Error downloading database: {str(e)}")
        return None


def create_reduced_database(input_db_path=None, output_db_path=None, context=None):
    """
    Create a reduced version of the taxonomy database containing only relevant taxa.
    
    This extracts only the taxa that are:
    1. Known contaminants
    2. Phages
    3. In the lineage of either of the above
    
    Args:
        input_db_path: Path to the full taxonomy database (optional)
        output_db_path: Path where to save the reduced database (optional)
        context: Optional Dagster execution context for logging
        
    Returns:
        Path to the reduced database file
    """
    log = context.log if context else logger
    
    # If no input path specified, use the default path
    if not input_db_path:
        input_db_path = TaxidDatabase.get_default_db_path()
    
    # If the input database doesn't exist, download it
    if not os.path.exists(input_db_path):
        log.info(f"Database not found at {input_db_path}, downloading...")
        downloaded_path = download_taxid_database(input_db_path, context=context)
        if downloaded_path:
            input_db_path = downloaded_path
        else:
            log.error("Failed to download the database")
            return None
    
    # If no output path specified, create one in the cache directory
    if not output_db_path:
        cache_dir = Path.home() / '.cache' / 'taxid_lineages'
        cache_dir.mkdir(parents=True, exist_ok=True)
        output_db_path = str(cache_dir / 'reduced-taxid-lineages.csv.gz')
    
    log.info(f"Creating reduced database from {input_db_path}")
    log.info(f"Output will be saved to {output_db_path}")
    
    # Set of taxids to include in the reduced database
    relevant_taxids = set()
    
    # First pass: identify all contaminants and phages
    try:
        with gzip.open(input_db_path, 'rt') as file:
            reader = csv.reader(file)
            header = next(reader)  # Get the header row
            
            # Find column indexes
            taxid_idx = header.index('taxid')
            is_phage_idx = header.index('is_phage')
            
            # Find lineage column indexes for taxonomic levels
            lineage_cols = {}
            for level in ['species', 'genus', 'family', 'order', 'class', 'phylum', 'kingdom', 'superkingdom']:
                try:
                    taxid_idx_level = header.index(f'{level}_taxid')
                    lineage_cols[level] = taxid_idx_level
                except ValueError:
                    pass
            
            # First pass: collect all phages and their lineage taxids
            log.info("First pass: identifying relevant taxa...")
            count = 0
            for row in reader:
                if len(row) <= max(taxid_idx, is_phage_idx):
                    continue  # Skip incomplete rows
                
                try:
                    taxid = int(row[taxid_idx])
                    is_phage = row[is_phage_idx].lower() == 'true'
                    
                    # Include all phages
                    if is_phage:
                        relevant_taxids.add(taxid)
                        
                        # Include all taxids in their lineage
                        for level_idx in lineage_cols.values():
                            if len(row) > level_idx and row[level_idx]:
                                try:
                                    lineage_taxid = int(row[level_idx])
                                    relevant_taxids.add(lineage_taxid)
                                except ValueError:
                                    pass
                    
                    count += 1
                    if count % 100000 == 0:
                        log.info(f"Processed {count} entries...")
                        
                except (ValueError, IndexError):
                    continue  # Skip problematic rows
            
            log.info(f"Identified {len(relevant_taxids)} relevant taxa out of {count} total")
    
        # Second pass: write only the relevant taxa to the output file
        log.info("Second pass: writing reduced database...")
        with gzip.open(input_db_path, 'rt') as infile, gzip.open(output_db_path, 'wt') as outfile:
            reader = csv.reader(infile)
            writer = csv.writer(outfile)
            
            # Write header
            header = next(reader)
            writer.writerow(header)
            
            # Write only relevant taxa
            count = 0
            written = 0
            for row in reader:
                if len(row) <= taxid_idx:
                    continue
                    
                try:
                    taxid = int(row[taxid_idx])
                    if taxid in relevant_taxids:
                        writer.writerow(row)
                        written += 1
                        
                    count += 1
                    if count % 100000 == 0:
                        log.info(f"Processed {count} entries, wrote {written}...")
                        
                except (ValueError, IndexError):
                    continue
            
            log.info(f"Reduced database created with {written} entries ({written/count*100:.1f}% of original)")
        
        return output_db_path
        
    except Exception as e:
        log.error(f"Error creating reduced database: {str(e)}")
        return None


def reload_taxid_database(db_path=None, context=None, download_if_missing=True, use_reduced=False):
    """
    Force reload of the taxonomy database.
    
    Args:
        db_path: Path to the taxonomy database file (optional)
        context: Optional Dagster execution context for logging
        download_if_missing: Whether to download the database if not found
        use_reduced: Whether to use a reduced database (faster loading)
        
    Returns:
        None
    """
    global _taxid_db
    log = context.log if context else logger
    
    # Reset the database state
    TaxidDatabase._database_loaded = False
    TaxidDatabase._taxid_to_info = {}
    
    # Check if we're in lightweight mode
    if USE_LIGHTWEIGHT_MODE:
        log.info("Using lightweight contaminant detection (USE_LIGHTWEIGHT_MODE=true)")
        log.info("This mode uses hardcoded lists and doesn't require database download")
        
        # Create a temporary __init__ method for lightweight mode
        orig_init = TaxidDatabase.__init__
        
        def init_with_context(self, db_path_inner=None):
            if not self._database_loaded:
                self._load_lightweight_database(context=context)
                
        # Temporarily replace init method
        TaxidDatabase.__init__ = init_with_context
        
        try:
            # Reinitialize with lightweight database
            _taxid_db = TaxidDatabase()
        finally:
            # Restore original method
            TaxidDatabase.__init__ = orig_init
            
        return None
    
    # If we're here, we're in regular mode
    
    # If no path specified, use the default path
    if not db_path:
        db_path = TaxidDatabase.get_default_db_path()
    
    # If use_reduced is True, try to use the reduced database
    if use_reduced and not db_path.endswith('reduced-taxid-lineages.csv.gz'):
        reduced_path = str(Path.home() / '.cache' / 'taxid_lineages' / 'reduced-taxid-lineages.csv.gz')
        if os.path.exists(reduced_path):
            log.info(f"Using reduced database: {reduced_path}")
            db_path = reduced_path
        else:
            log.info(f"Reduced database not found, creating from {db_path}")
            reduced_path = create_reduced_database(db_path, context=context)
            if reduced_path:
                db_path = reduced_path
    
    # If the database doesn't exist and download_if_missing is True, download it
    if download_if_missing and not os.path.exists(db_path):
        log.info(f"Database not found at {db_path}, downloading...")
        downloaded_path = download_taxid_database(db_path, context=context)
        if downloaded_path:
            db_path = downloaded_path
    
    # Create a temporary __init__ method that includes context
    orig_init = TaxidDatabase.__init__
    
    def init_with_context(self, db_path_inner=None):
        if not self._database_loaded:
            self._load_database(db_path_inner or self.get_default_db_path(), context=context)
    
    # Temporarily replace init method
    TaxidDatabase.__init__ = init_with_context
    
    try:
        # Reinitialize with new path if provided
        _taxid_db = TaxidDatabase(db_path)
    finally:
        # Restore original method
        TaxidDatabase.__init__ = orig_init
    
    return None
