# Ghost Metagenomic Pipeline Report

{% if executive_summary %}
## Executive Summary
{{ executive_summary }}

---
{% endif %}

## Batch Overview
- **Batch ID:** {{batch_id}}
- **Analysis Date:** {{analysis_date}}
- **Samples Analyzed:** {{total_samples}}

---

## Summary of Findings

- **Positive Detections:** {{positive_detections}} across {{samples_with_detections}} samples
  {% if czid_hit_count or blast_hit_count %}- Detection Sources: {{czid_hit_count|default(0)}} CZID hits, {{blast_hit_count|default(0)}} BLAST hits{% endif %}
- **Pathogen Categories:** {{pathogen_categories}}
- **Confidence Breakdown:**
  - High: {{high_confidence}}
  - Moderate: {{moderate_confidence}}
  - Low (False Positive): {{low_confidence}}
  - Ambiguous: {{ambiguous_detections}}
- **Most Common Pathogen:** {{top_pathogen}} (found in {{top_pathogen_count}} samples)
- **Samples with Multiple Hits:** {{multi_pathogen_samples}}
- **Samples with No Hits:** {{no_detection_samples}}

{% if findings_insights %}
### Findings Analysis
{{ findings_insights }}
{% endif %}

---

## Top Pathogen Detections

### Top 5 Pathogens Detected

{% for pathogen in top_pathogens %}
#### {{loop.index}}. **{{pathogen.taxon}}**
- **Found in:** {{pathogen.sample_count}} samples
- **Confidence:** {{pathogen.confidence}}
- **Average Alignment Quality:** {{pathogen.avg_alignment_quality}}
- **Sample(s):** {{pathogen.sample_list}}
{% if pathogen.priority_pathogen == 'Yes' %}
- **PRIORITY PATHOGEN**
{% endif %}

{% endfor %}

---

## Per-Sample Pathogen Detection

{% for sample in samples %}
{% if sample.groups %}
### Sample: {{ sample.name }}
- **Total Detections:** {{ sample.total_detections }}
- **Clinical Relevance:** {{ sample.clinical_relevance }}

{% for group in sample.groups %}
#### {{ group.name }} (Genus)
{% for pathogen in group.pathogens %}
- **{{ pathogen.taxon }}** 
  - Detection Call: {{ pathogen.final_call }}
  - Source: {{ pathogen.detection_source|default('CZID hit') }}
  - Confidence: {{ pathogen.confidence_level|default(pathogen.alignment_quality) }}
  {% if pathogen.priority_pathogen == 'Yes' %}- **PRIORITY PATHOGEN**{% endif %}
  {% if pathogen.rationale %}- Rationale: {{ pathogen.rationale }}{% endif %}
{% endfor %}
{% endfor %}

{% endif %}
{% endfor %}

---

## Confidence & Quality

**Confidence Profiles:**
- High: {{high_confidence_count}} ({{high_pct}}%)
- Moderate: {{moderate_confidence_count}} ({{moderate_pct}}%)
- Low (False Positive): {{low_confidence_count}} ({{low_pct}}%)
- Ambiguous: {{ambiguous_confidence_count}} ({{ambiguous_pct}}%)

{% if technical_assessment %}
### Quality Assessment
{{ technical_assessment }}
{% endif %}

---

## Recommendations

### Immediate Actions
1. **High-Risk Samples:** {{high_risk_samples}}
   _Reason:_ {{high_risk_reason}}
   _Recommended Action:_ {{high_risk_action}}

2. **Confirmatory Testing:**
   - Targets: {{confirmatory_targets}}
   - Method: {{confirmatory_method}}
   - Urgency: {{confirmatory_priority}}

### Further Investigations
- **Ambiguous Cases:** {{ambiguous_sample_list}}
  - Suggested Workflows: {{ambiguous_suggestions}}

- **Contamination Review:** {{contamination_note}}

---

## Technical Notes

- Sequencing Platform: {{platform}}
- Pipeline: {{pipeline_description}} GHOST MGS Pipeline v1.0
- Classifier: {{classifier_model}} CZID Illumina mNGS Pipeline v8.3
- Reference DBs: {{databases}} NCBI NT/NR, VirusHost DB

---

## Contact

- Analyst: {{analyst_name}} Krasue LLM
- Support: {{support_contact}} info@opendream.co.th

*Generated: {{report_datetime}}*
*Analysis ID: {{analysis_id}}*
