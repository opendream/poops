"""
Unit tests for the common_contaminants module.
"""

import unittest
import pandas as pd
from ghost_pipeline.mgs_analysis_workflow.resources.common_contaminants import (
    is_known_contaminant,
    filter_contaminants_from_dataframe,
    get_contaminants_from_dataframe,
    check_is_phage,
    is_lab_specific_phage
)

class TestCommonContaminants(unittest.TestCase):
    def test_is_known_contaminant_by_taxid(self):
        """Test contaminant detection using taxid."""
        # Known contaminant taxids
        self.assertTrue(is_known_contaminant(taxid=562))  # E. coli
        self.assertTrue(is_known_contaminant(taxid=1280))  # S. aureus
        
        # Non-contaminant taxids
        self.assertFalse(is_known_contaminant(taxid=9606))  # Human
        self.assertFalse(is_known_contaminant(taxid=10090))  # Mouse
    
    def test_is_known_contaminant_by_name(self):
        """Test contaminant detection using name."""
        # Known contaminants by name
        self.assertTrue(is_known_contaminant(taxon_name="Escherichia coli"))
        self.assertTrue(is_known_contaminant(taxon_name="Staphylococcus aureus"))
        self.assertTrue(is_known_contaminant(taxon_name="Propionibacterium acnes"))
        self.assertTrue(is_known_contaminant(taxon_name="Cutibacterium acnes"))
        
        # Lab phages
        self.assertTrue(is_known_contaminant(taxon_name="Enterobacteria phage lambda"))
        self.assertTrue(is_known_contaminant(taxon_name="T4 phage"))
        
        # Legitimate pathogens (shouldn't be filtered)
        self.assertFalse(is_known_contaminant(taxon_name="Zaire ebolavirus"))
        self.assertFalse(is_known_contaminant(taxon_name="SARS-CoV-2"))
        self.assertFalse(is_known_contaminant(taxon_name="Influenza A virus"))
        self.assertFalse(is_known_contaminant(taxon_name="Hepatitis B virus"))
        
        # Random text
        self.assertFalse(is_known_contaminant(taxon_name="Not a microbe"))
    
    def test_check_is_phage(self):
        """Test phage detection."""
        self.assertTrue(check_is_phage(10847, "Enterobacteria phage T4"))
        self.assertTrue(check_is_phage(None, "Lambda phage"))
        self.assertTrue(check_is_phage(None, "Bacteriophage XYZ"))
        self.assertTrue(check_is_phage(None, "Caudoviricetes sp."))
        
        self.assertFalse(check_is_phage(9606, "Homo sapiens"))
        self.assertFalse(check_is_phage(None, "Escherichia coli"))
    
    def test_is_lab_specific_phage(self):
        """Test lab-specific phage detection."""
        self.assertTrue(is_lab_specific_phage("T4 phage"))
        self.assertTrue(is_lab_specific_phage("Enterobacteria phage lambda"))
        self.assertTrue(is_lab_specific_phage("PhiX174"))
        
        self.assertFalse(is_lab_specific_phage("Acidianus bottle-shaped virus"))
        self.assertFalse(is_lab_specific_phage("Marine phage XYZ"))
    
    def test_filter_dataframe(self):
        """Test filtering contaminants from a DataFrame."""
        # Create test DataFrame
        test_df = pd.DataFrame({
            'tax_id': [562, 1280, 9606, 10090, 10847],
            'name': [
                'Escherichia coli', 
                'Staphylococcus aureus', 
                'Homo sapiens',
                'Mus musculus',
                'Enterobacteria phage T4'
            ],
            'count': [100, 200, 300, 400, 500]
        })
        
        # Filter contaminants
        filtered_df = filter_contaminants_from_dataframe(test_df)
        
        # Should remove E. coli, S. aureus, and T4 phage (3 rows)
        self.assertEqual(len(filtered_df), 2)
        
        # Check that only human and mouse remain
        self.assertTrue(9606 in filtered_df['tax_id'].values)
        self.assertTrue(10090 in filtered_df['tax_id'].values)
        self.assertFalse(562 in filtered_df['tax_id'].values)
        self.assertFalse(1280 in filtered_df['tax_id'].values)
        self.assertFalse(10847 in filtered_df['tax_id'].values)
    
    def test_get_contaminants(self):
        """Test getting contaminants from a DataFrame."""
        # Create test DataFrame
        test_df = pd.DataFrame({
            'tax_id': [562, 1280, 9606, 10090, 10847],
            'name': [
                'Escherichia coli', 
                'Staphylococcus aureus', 
                'Homo sapiens',
                'Mus musculus',
                'Enterobacteria phage T4'
            ],
            'count': [100, 200, 300, 400, 500]
        })
        
        # Get contaminants info
        result_df = get_contaminants_from_dataframe(test_df)
        
        # Should mark 3 rows as contaminants
        self.assertEqual(sum(result_df['is_contaminant']), 3)
        
        # Check specific rows
        self.assertTrue(result_df.loc[0, 'is_contaminant'])  # E. coli
        self.assertTrue(result_df.loc[1, 'is_contaminant'])  # S. aureus
        self.assertFalse(result_df.loc[2, 'is_contaminant'])  # Human
        self.assertFalse(result_df.loc[3, 'is_contaminant'])  # Mouse
        self.assertTrue(result_df.loc[4, 'is_contaminant'])  # T4 phage


if __name__ == '__main__':
    unittest.main()
