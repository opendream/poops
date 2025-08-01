"""
Module for managing pathogen list data from CZ ID
"""
import os
import json
import time
import logging
import requests
from typing import Set, Dict, Any, Optional

# URL for the CZ ID pathogen list
PATHOGEN_LIST_URL = "https://czid.org/pathogen_list.json"

# Default cache expiration in seconds (1 day)
DEFAULT_CACHE_EXPIRATION = 86400

# Local cache file path
CACHE_DIR = os.path.dirname(os.path.abspath(__file__))
CACHE_FILE = os.path.join(CACHE_DIR, "pathogen_list_cache.json")


def fetch_pathogen_list(force_refresh: bool = False) -> Set[int]:
    """
    Fetch pathogen list from CZ ID or local cache
    
    Args:
        force_refresh: Whether to force a refresh from the remote source
        
    Returns:
        Set of tax IDs representing known pathogens
    """
    cached_data = _read_cache() if not force_refresh else None
    
    if cached_data and not _is_cache_expired(cached_data):
        return _extract_taxids(cached_data)
    
    # Need to fetch from remote source
    try:
        logging.info(f"Fetching pathogen list from {PATHOGEN_LIST_URL}")
        response = requests.get(PATHOGEN_LIST_URL, timeout=10)
        response.raise_for_status()
        
        # Parse the response
        data = response.json()
        
        # Save to cache
        _save_cache(data)
        
        return _extract_taxids(data)
        
    except Exception as e:
        logging.error(f"Error fetching pathogen list: {str(e)}")
        
        # Fall back to cached data if available, even if expired
        if cached_data:
            logging.warning("Falling back to expired cache")
            return _extract_taxids(cached_data)
        
        # Fall back to empty set as last resort
        logging.warning("No pathogen data available - using empty set")
        return set()


def _read_cache() -> Optional[Dict[str, Any]]:
    """Read the pathogen list from local cache"""
    if not os.path.exists(CACHE_FILE):
        return None
    
    try:
        with open(CACHE_FILE, 'r') as f:
            data = json.load(f)
        return data
    except Exception as e:
        logging.warning(f"Error reading cache file: {str(e)}")
        return None


def _save_cache(data: Dict[str, Any]) -> None:
    """Save the pathogen list to local cache"""
    try:
        # Add timestamp to the data
        data_with_timestamp = {
            'timestamp': time.time(),
            'data': data
        }
        
        with open(CACHE_FILE, 'w') as f:
            json.dump(data_with_timestamp, f)
        
        logging.info(f"Cached pathogen list to {CACHE_FILE}")
    except Exception as e:
        logging.error(f"Error saving cache file: {str(e)}")


def _is_cache_expired(cached_data: Dict[str, Any]) -> bool:
    """Check if the cached data is expired"""
    timestamp = cached_data.get('timestamp', 0)
    age = time.time() - timestamp
    return age > DEFAULT_CACHE_EXPIRATION


def _extract_taxids(data: Dict[str, Any]) -> Set[int]:
    """Extract tax IDs from the pathogen list data"""
    if 'data' in data:
        # Handle our cached format with timestamp wrapper
        data = data['data']
    
    pathogens = data.get('pathogens', [])
    return {int(p['tax_id']) for p in pathogens if 'tax_id' in p}


# Fallback list in case we can't access the remote source or local cache
# This list contains commonly known pathogens but should only be used as a last resort
FALLBACK_PATHOGENS = {
    573,   # Klebsiella pneumoniae
    632,   # Yersinia pestis
    666,   # Vibrio cholerae
    813,   # Chlamydia trachomatis
    1313,  # Streptococcus pneumoniae
    1392,  # Bacillus anthracis
    1773,  # Mycobacterium tuberculosis
    1901,  # Streptococcus pyogenes
    1902,  # Streptococcus agalactiae
    5207,  # Cryptococcus neoformans
    5476,  # Candida albicans
    11053, # Dengue virus
    11234, # Measles virus
    11320, # Influenza A virus
    64320, # Neisseria meningitidis
    158879,# MRSA (Staphylococcus aureus)
    199310,# Salmonella enterica
}
