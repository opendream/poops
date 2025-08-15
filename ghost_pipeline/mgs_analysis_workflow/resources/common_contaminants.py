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

# Phage families tax IDs
PHAGE_FAMILIES_TAXIDS = [
    10472, 10474, 10477, 10656, 10659, 10662, 10699, 10744, 10841, 10860,
    10877, 11989, 157897, 292638, 324686, 423358, 573053, 1232737
]

# Phage taxon IDs
PHAGE_TAXIDS = [
    10680, 10696, 10765, 12340, 12366, 12371, 12374, 12375, 12386, 12388, 12392, 
    12403, 12404, 12405, 12408, 12409, 12412, 12420, 12424, 12425, 12427, 28368, 
    31505, 31760, 33768, 33769, 33771, 36342, 37953, 38018, 39425, 41669, 42171, 
    42172, 42173, 45331, 45332, 45441, 48224, 54392, 57476, 60457, 63117, 65388, 
    73492, 75590, 76262, 77920, 86065, 100637, 100638, 100639, 100640, 103371, 
    105686
]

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

PHAGE_KEYWORDS = ['phage', 'bacteriophage', 'virophage', 'cyanophage', 'mycobacteriophage', 
              'viridae', 'virus', 'lambdoid', 'siphoviridae', 'myoviridae', 'podoviridae', 
              'microviridae', 'corticoviridae', 'tectiviridae', 'leviviridae', 'cystoviridae', 
              'inoviridae', 'plasmaviridae', 'rudiviridae']


def check_is_phage(taxid: int, taxon_name: str, lineage: dict = None) -> bool:
    """
    Check if a taxon is a phage based on its taxonomy ID and name.
    
    Args:
        taxid: The taxonomy ID to check
        taxon_name: Scientific name of the organism
        lineage: Optional lineage dictionary with additional taxonomic information
        
    Returns:
        Boolean indicating whether this is a phage
    """
    # Ensure we have an integer taxid for comparison
    try:
        taxid = int(taxid) if taxid else None
    except (ValueError, TypeError):
        taxid = None
    
    # Check if the taxid is directly in the phage taxids list
    if taxid and taxid in PHAGE_TAXIDS:
        return True
    
    # Convert name to lowercase for case-insensitive checking
    name_lower = taxon_name.lower() if taxon_name else ""
    
    # Check for phage keywords in the name
    if any(keyword in name_lower for keyword in PHAGE_KEYWORDS):
        return True
    
    # Check lineage information if provided
    if lineage and isinstance(lineage, dict):
        names_to_check = []
        
        # Collect all available name fields from lineage
        for field in ['name', 'species_name', 'genus_name']:
            if field in lineage and lineage[field]:
                names_to_check.append(str(lineage[field]).lower())
        
        # Also check specific taxonomic level names
        for level in ['species', 'genus', 'family', 'order', 'class', 'phylum', 'kingdom', 'superkingdom']:
            name_key = f"{level}_name"
            if name_key in lineage and lineage[name_key]:
                names_to_check.append(str(lineage[name_key]).lower())
        
        # Check all collected names for phage keywords
        if any(any(keyword in name for keyword in PHAGE_KEYWORDS) for name in names_to_check):
            return True
        
        # Check family taxid
        family_taxid = lineage.get('family_taxid')
        if family_taxid:
            try:
                family_taxid = int(family_taxid)
                if family_taxid in PHAGE_FAMILIES_TAXIDS:
                    return True
            except (ValueError, TypeError):
                pass
    
    return False


def is_known_contaminant(tax_id, taxon_name: str, lineage: dict = None) -> bool:
    """
    Check if a taxon is a known laboratory contaminant or phage.
    
    Args:
        tax_id: NCBI taxonomy ID (can be int or str)
        taxon_name: Scientific name of the organism
        lineage: Optional lineage dictionary with additional taxonomic information
        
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
    
    # Check if it's a phage using the enhanced phage detection
    if check_is_phage(tax_id, taxon_name, lineage):
        return True
    
    # Check common name patterns for contaminants (case-insensitive)
    lower_name = taxon_name.lower() if taxon_name else ""
    
    # Check for common contaminant genera
    for genus in CONTAMINANT_GENERA:
        if lower_name.startswith(genus + ' '):
            return True
    
    return False
