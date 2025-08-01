"""
Unit tests for pathogen list functionality
"""
import os
import json
import time
import unittest
from unittest import mock

from czid_workflow.resources.pathogen_list import (
    fetch_pathogen_list,
    _extract_taxids,
    _is_cache_expired,
    FALLBACK_PATHOGENS
)


class TestPathogenList(unittest.TestCase):
    """Test the pathogen list functionality"""
    
    def test_extract_taxids(self):
        """Test extracting tax IDs from pathogen list data"""
        # Test with direct data format
        data = {
            "pathogens": [
                {"tax_id": 573, "name": "Klebsiella pneumoniae"},
                {"tax_id": 632, "name": "Yersinia pestis"}
            ]
        }
        expected = {573, 632}
        result = _extract_taxids(data)
        self.assertEqual(result, expected)
        
        # Test with cached format (with timestamp wrapper)
        cached_data = {
            "timestamp": time.time(),
            "data": {
                "pathogens": [
                    {"tax_id": 573, "name": "Klebsiella pneumoniae"},
                    {"tax_id": 632, "name": "Yersinia pestis"}
                ]
            }
        }
        result = _extract_taxids(cached_data)
        self.assertEqual(result, expected)
    
    def test_is_cache_expired(self):
        """Test cache expiration check"""
        # Fresh cache (just created)
        fresh_cache = {"timestamp": time.time()}
        self.assertFalse(_is_cache_expired(fresh_cache))
        
        # Expired cache (created 2 days ago)
        two_days_ago = time.time() - (2 * 86400)
        expired_cache = {"timestamp": two_days_ago}
        self.assertTrue(_is_cache_expired(expired_cache))
    
    @mock.patch('czid_workflow.resources.pathogen_list.requests.get')
    @mock.patch('czid_workflow.resources.pathogen_list._read_cache')
    @mock.patch('czid_workflow.resources.pathogen_list._save_cache')
    def test_fetch_pathogen_list_remote(self, mock_save_cache, mock_read_cache, mock_get):
        """Test fetching pathogen list from remote source"""
        # Setup mock response
        mock_response = mock.MagicMock()
        mock_response.json.return_value = {
            "pathogens": [
                {"tax_id": 573, "name": "Klebsiella pneumoniae"},
                {"tax_id": 632, "name": "Yersinia pestis"}
            ]
        }
        mock_get.return_value = mock_response
        
        # No cache available
        mock_read_cache.return_value = None
        
        result = fetch_pathogen_list()
        
        # Check results
        self.assertEqual(result, {573, 632})
        mock_get.assert_called_once()
        mock_save_cache.assert_called_once()
    
    @mock.patch('czid_workflow.resources.pathogen_list.requests.get')
    @mock.patch('czid_workflow.resources.pathogen_list._read_cache')
    def test_fetch_pathogen_list_from_cache(self, mock_read_cache, mock_get):
        """Test fetching pathogen list from cache"""
        # Setup mock cache
        mock_read_cache.return_value = {
            "timestamp": time.time(),  # Fresh cache
            "data": {
                "pathogens": [
                    {"tax_id": 573, "name": "Klebsiella pneumoniae"},
                    {"tax_id": 632, "name": "Yersinia pestis"}
                ]
            }
        }
        
        result = fetch_pathogen_list()
        
        # Check results - should use cache
        self.assertEqual(result, {573, 632})
        mock_get.assert_not_called()
    
    @mock.patch('czid_workflow.resources.pathogen_list.requests.get')
    @mock.patch('czid_workflow.resources.pathogen_list._read_cache')
    def test_fetch_pathogen_list_fallback(self, mock_read_cache, mock_get):
        """Test fallback behavior when remote fails and no cache"""
        # No cache available
        mock_read_cache.return_value = None
        
        # Remote source fails
        mock_get.side_effect = Exception("Connection error")
        
        result = fetch_pathogen_list()
        
        # Should return empty set as fallback
        self.assertEqual(result, set())
        
        # Check fallback pathogens
        self.assertTrue(len(FALLBACK_PATHOGENS) > 0)
        self.assertTrue(573 in FALLBACK_PATHOGENS)  # Klebsiella pneumoniae


if __name__ == '__main__':
    unittest.main()
