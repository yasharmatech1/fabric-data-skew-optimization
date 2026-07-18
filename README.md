# Enterprise Retail Data Platform on Microsoft Fabric: Mitigating Data Skew via PySpark Salting

This repository contains an end-to-end, production-grade data engineering project implemented on **Microsoft Fabric**. It demonstrates a robust pattern for handling **severe data skew** during large-scale joins in a Lakehouse environment using the **Salting Technique** in PySpark.

---

## 💻 Project Architecture & Workflow

The architecture follows the industry-standard **Medallion (Bronze -> Silver -> Gold)** pattern powered entirely by Microsoft Fabric's SaaS ecosystem: