"""
Common contaminants and phages in metagenomic experiments.

This module contains definitions of common laboratory contaminants, 
water contaminants, skin microbiome contaminants, and phages that are 
frequently encountered in metagenomic experiments.

References:
- Eisenhofer et al. (2019) "Contamination in Low Microbial Biomass Microbiome Studies"
- Salter et al. (2014) "Reagent and laboratory contamination can critically impact sequence-based microbiome analyses"
- Roux et al. (2017) "Benchmarking viromics: an in silico evaluation of metagenome-enabled estimates of viral community composition and diversity"
"""

# Dictionary mapping taxonomy IDs to organism names for known contaminants
COMMON_CONTAMINANT_TAXA = {
    # Common lab/reagent contaminants (bacterial)
    10463: "Propionibacterium acnes",  # Now Cutibacterium acnes
    1747: "Cutibacterium acnes",
    1398: "Bacillus sp.",
    1396: "Bacillus cereus",
    1423: "Bacillus subtilis",
    28901: "Salmonella enterica",
    562: "Escherichia coli",
    573: "Klebsiella pneumoniae",
    287: "Pseudomonas aeruginosa",
    1279: "Staphylococcus sp.",
    1280: "Staphylococcus aureus",
    1351: "Enterococcus faecalis",
    1352: "Enterococcus faecium",
    2049: "Acinetobacter sp.",
    470: "Acinetobacter baumannii",
    1313: "Streptococcus pneumoniae",
    1314: "Streptococcus pyogenes",
    1637: "Listeria monocytogenes",
    
    # Common water contaminants
    13689: "Sphingomonas sp.",
    28050: "Sphingobium sp.",
    80864: "Comamonas sp.",
    80840: "Ralstonia sp.",
    106589: "Cupriavidus sp.",
    75: "Caulobacter sp.",
    75682: "Caulobacter sp. variant",
    41295: "Rhodococcus sp.",
    194: "Campylobacter sp.",
    29521: "Bradyrhizobium sp.",
    374: "Bradyrhizobium japonicum",

    # Common skin microbiome contaminants
    1716: "Corynebacterium sp.",
    1269: "Micrococcus luteus",
    1663: "Arthrobacter sp.",
    1282: "Staphylococcus epidermidis",
    1292: "Staphylococcus warneri",

    # Common phages used in laboratories
    10847: "Enterobacteria phage T4",
    10699: "Enterobacteria phage lambda", 
    12175: "Enterobacteria phage M13",
    10756: "Enterobacteria phage T7",
    10665: "Escherichia phage T5", 
    10744: "Enterobacteria phage T3",
    10870: "Escherichia virus T2",
    10760: "Enterobacteria phage P2",
    10731: "Enterobacteria phage P1",
    2832643: "Caudoviricetes sp.",  # Placeholder for Caudoviricetes sp. (general phage class)
    38018: "Bacteriophage sp.",  # General bacteriophage class
    2960088: "Crassvirales sp.",
    2748378: "Cressdnaviricota sp.",
    2809572: "Mitoviridae sp.",

    # Common viral contaminants in reagents
    10798: "Escherichia virus PhiX174", # PhiX is commonly used as control in Illumina sequencing
}


# Lists of common contaminant genera and phage keywords for name-based identification
CONTAMINANT_GENERA = [
    'achromobacter', 'acinetobacter', 'actinomyces', 'aerococcus', 
    'afipia', 'bacillus', 'bradyrhizobium', 'brevundimonas',
    'burkholderia', 'corynebacterium', 'cutibacterium', 'delftia', 
    'escherichia', 'klebsiella', 'lactobacillus', 'legionella',
    'methylobacterium', 'micrococcus', 'mycobacterium', 'propionibacterium',
    'pseudomonas', 'ralstonia', 'sphingomonas', 'staphylococcus',
    'stenotrophomonas', 'streptococcus', 'caudoviricetes'
]

PHAGE_KEYWORDS = ['phage', 'bacteriophage']

COMMON_PHAGE_HOSTS = [
    'escherichia', 'enterobacteria', 'staphylococcus', 
    'pseudomonas', 'bacillus', 'lactococcus', 'streptococcus'
]


def is_known_contaminant(tax_id, taxon_name: str) -> bool:
    """
    Check if a taxon is a known laboratory contaminant or phage.
    
    Args:
        tax_id: NCBI taxonomy ID (can be int or str)
        taxon_name: Scientific name of the organism
        
    Returns:
        True if the taxon is a known contaminant, False otherwise
    """
    # Handle tax_id that might be string or int
    try:
        if isinstance(tax_id, str):
            tax_id_int = int(tax_id)
        else:
            tax_id_int = tax_id
            
        # Check if tax_id matches known contaminants
        if tax_id_int in COMMON_CONTAMINANT_TAXA:
            return True
    except (ValueError, TypeError):
        # If tax_id can't be converted to int, just continue with name-based checks
        pass
    
    # Check common name patterns for contaminants (case-insensitive)
    lower_name = taxon_name.lower()
    
    # Check for common phage keywords
    if any(keyword in lower_name for keyword in PHAGE_KEYWORDS):
        # Further check if it's a known environmental or lab phage
        if any(host in lower_name for host in COMMON_PHAGE_HOSTS):
            return True
    
    # Check for common contaminant genera
    for genus in CONTAMINANT_GENERA:
        if lower_name.startswith(genus + ' '):
            return True
    
    return False
