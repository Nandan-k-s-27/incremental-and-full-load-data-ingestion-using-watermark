"""
tests/test_naming.py
=====================
Unit tests for utils/naming.py. Pure string-logic, no Spark/mocking
needed.

CHANGED: updated for the v2 table-first convention ("{table}_{source_system}",
schema always dropped) -- see naming.py's module docstring for why.
"""

from __future__ import annotations

from databricks_poc.utils.naming import bronze_identifier, bronze_location, bronze_table_name


def test_bronze_identifier_drops_schema_when_present():
    # CHANGED: schema is now discarded unconditionally, not preserved.
    assert bronze_identifier("AdventureWorksLT", "SalesLT.Customer") == "Customer_AdventureWorksLT"


def test_bronze_identifier_handles_schemaless_table():
    # MongoDB collections / MySQL tables have no schema segment in
    # source_table -- same table-name-only behavior either way now.
    assert bronze_identifier("Sample_Retail_Ops", "fabric_rolls") == "fabric_rolls_Sample_Retail_Ops"


def test_bronze_identifier_disambiguates_same_table_name_across_sources():
    # Core guarantee this module provides: two DIFFERENT source_systems
    # with an identically-named table must never collide.
    a = bronze_identifier("AdventureWorksLT", "SalesLT.Customer")
    b = bronze_identifier("SomeOtherSource", "dbo.Customer")
    assert a != b


def test_bronze_identifier_puts_table_name_first():
    # Explicit design requirement: table name is the first segment, so
    # ADLS/Unity Catalog alphabetical listing groups same-named tables
    # from different sources together.
    identifier = bronze_identifier("AdventureWorksLT", "SalesLT.Customer")
    assert identifier.startswith("Customer")


def test_bronze_identifier_sanitizes_invalid_characters():
    assert bronze_identifier("My Source", "schema.My Table") == "My_Table_My_Source"


def test_bronze_table_name_is_catalog_qualified():
    name = bronze_table_name("AdventureWorksLT", "SalesLT.Customer")
    assert name == "datawarehouse_poc.bronze.Customer_AdventureWorksLT"


def test_bronze_location_uses_identifier_as_folder_name():
    location = bronze_location("AdventureWorksLT", "SalesLT.Customer")
    assert location.endswith("/Customer_AdventureWorksLT")
    assert location.startswith("abfss://")