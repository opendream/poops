# 🧬 Ghost MGS Pipeline Report

{% if executive_summary %}
## 📋 Executive Summary
{{ executive_summary }}

---
{% endif %}

## 🧾 Batch Overview
- **Batch ID:** {{batch_id}}
- **Analysis Date:** {{analysis_date}}
- **Samples Analyzed:** {{total_samples}}

---

## 📊 Summary of Findings

- **Positive Detections:** {{positive_detections}} across {{samples_with_detections}} samples
- **Pathogen Categories:** {{pathogen_categories}}  
- **Confidence Breakdown:**  
  - High: {{high_confidence}}  
  - Moderate: {{moderate_confidence}}  
  - Ambiguous: {{ambiguous_detections}}  
- **Most Common Pathogen:** {{top_pathogen}} (found in {{top_pathogen_count}} samples)  
- **Samples with Multiple Hits:** {{multi_pathogen_samples}}  
- **Samples with No Hits:** {{no_detection_samples}}

{% if findings_insights %}
### 🔍 Findings Analysis
{{ findings_insights }}
{% endif %}

---

## 🧪 Per-Sample Pathogen Detection

{% for sample in samples %}
### 🔬 Sample: {{sample.name}}

#### Detected Organisms

{% for group in sample.groups %}
**{{ group.name }}**  
{% for pathogen in group.pathogens %}
- **{{pathogen.taxon}}** (Tax ID: {{pathogen.tax_id}})
  - Confidence: {{pathogen.final_call}}
  - Alignment Quality: {{pathogen.alignment_quality}}
  - Rationale: {{pathogen.rationale}}
  {% if pathogen.priority_pathogen == 'Yes' %}
  - **PRIORITY PATHOGEN**: {{pathogen.priority_pathogen_rationale}}
  {% endif %}
{% endfor %}
{% endfor %}

**Summary:**  
- Detections: {{sample.total_detections}}  
- Most Confident Hit: {{sample.top_pathogen}} ({{sample.top_confidence}})  
- Clinical Relevance: {{sample.clinical_relevance}}

---
{% endfor %}

---

## 📈 Confidence & Quality

**Confidence Profiles:**  
- High: {{high_confidence_count}} ({{high_pct}}%)  
- Moderate: {{moderate_confidence_count}} ({{moderate_pct}}%)  
- Ambiguous: {{ambiguous_confidence_count}} ({{ambiguous_pct}}%)

{% if technical_assessment %}
### 🧪 Quality Assessment
{{ technical_assessment }}
{% endif %}

---

## 🔧 Recommendations

### 🚨 Immediate Actions
1. **High-Risk Samples:** {{high_risk_samples}}  
   _Reason:_ {{high_risk_reason}}  
   _Recommended Action:_ {{high_risk_action}}

2. **Confirmatory Testing:**  
   - Targets: {{confirmatory_targets}}  
   - Method: {{confirmatory_method}}  
   - Urgency: {{confirmatory_priority}}

### 🔍 Further Investigations
- **Ambiguous Cases:** {{ambiguous_sample_list}}  
  - Suggested Workflows: {{ambiguous_suggestions}}

- **Contamination Review:** {{contamination_note}}

### 🩺 Clinical/Research/Outbreak Outlook
- **Outbreak Potential:** {{outbreak_potential}}
- **Clinical Impact:** {{clinical_summary}}  
- **Research Potential:** {{research_opportunities}}

---

## 📚 Technical Notes

- Platform: {{platform}} sequencer
- Pipeline: {{pipeline_description}} GHOST MGS Pipeline v1.0
- Classifier: {{classifier_model}}
- Reference DBs: {{databases}}
**Controls Used:**  
- Contamination: {{contamination_controls}}  
- Positive: {{positive_controls}}  
- Negative: {{negative_controls}}

---

## 📞 Contact

- Analyst: {{analyst_name}}
- Admin: {{admin_name}} ({{admin_contact}})
- Support: {{support_contact}}

*Generated: {{report_datetime}}*  
*Analysis ID: {{analysis_id}}*
