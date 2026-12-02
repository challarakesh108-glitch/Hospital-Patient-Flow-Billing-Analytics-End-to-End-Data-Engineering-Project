# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC FROM healthcare.healthcare_schema.bronze_patients;
# MAGIC
# MAGIC
# MAGIC SELECT COUNT(*)
# MAGIC FROM healthcare.healthcare_schema.bronze_appointments;
# MAGIC
# MAGIC
# MAGIC SELECT COUNT(*)
# MAGIC FROM healthcare.healthcare_schema.bronze_admissions;
# MAGIC
# MAGIC
# MAGIC SELECT COUNT(*)
# MAGIC FROM healthcare.healthcare_schema.bronze_billing;
# MAGIC