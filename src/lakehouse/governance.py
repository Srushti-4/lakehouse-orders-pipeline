"""Unity Catalog governance for the customer data: a column mask on names, a row filter by city, PII tags.

The policies are SQL functions. Their bodies are generated here so the logic is unit-tested on local Spark
(with the identity checks swapped for literals); notebook 05 applies them on Databricks.

Who sees what:
  - the pipeline's own identity (the job owner) and members of `pii_readers` see real names; everyone else
    sees "C***". The pipeline must read real values - its SCD2 MERGE compares names. In production the
    owner would be a service principal.
  - `lakehouse_admins` (and the job owner) see every city; regional analyst groups see only the cities
    mapped to them in the `region_access` table - access changes are a row insert, not a code change.
"""
from __future__ import annotations

PII_GROUP = "pii_readers"
ADMIN_GROUP = "lakehouse_admins"
REGION_ACCESS = {"analysts_south": ("Bengaluru", "Chennai", "Hyderabad"),
                 "analysts_west": ("Mumbai", "Pune"),
                 "analysts_north": ("Delhi",)}
MASKED_COLUMNS = {"dim_customer": "name", "gold_customer_value": "name"}
ROW_FILTERS = {"gold_daily_city_sales": "city", "gold_customer_value": "city"}
PII_TAGS = {"dim_customer": {"customer_id": "identifier", "name": "name"},
            "gold_customer_value": {"customer_id": "identifier", "name": "name"},
            "silver_orders": {"customer_id": "identifier"}}


def _q(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def privileged(owner: str, group: str) -> str:
    """SQL: true for the pipeline owner or a member of `group`."""
    return f"(current_user() = {_q(owner)} OR is_account_group_member({_q(group)}))"


def mask_body(column: str, privileged_sql: str) -> str:
    """SQL expression for the name mask: the real value for privileged users, else first letter + ***."""
    return f"CASE WHEN {privileged_sql} THEN {column} ELSE concat(left({column}, 1), '***') END"


def row_filter_body(city: str, admin_sql: str, mapping_table: str, member_sql: str) -> str:
    """SQL condition for the city row filter. `member_sql` decides membership of `m.group_name`."""
    return (f"{admin_sql} OR EXISTS (SELECT 1 FROM {mapping_table} m "
            f"WHERE m.city = {city} AND {member_sql})")


def policy_statements(db: str, owner: str) -> list[str]:
    """Every statement notebook 05 runs, in order. All are idempotent."""
    mapping = f"{db}.region_access"
    city_rule = row_filter_body("row_city", privileged(owner, ADMIN_GROUP), mapping,
                                "is_account_group_member(m.group_name)")
    rows = ", ".join(f"({_q(g)}, {_q(c)})" for g, cities in REGION_ACCESS.items() for c in cities)
    stmts = [
        f"CREATE OR REPLACE TABLE {mapping} (group_name STRING, city STRING) "
        "COMMENT 'Which analyst group may see which city (used by the city_filter row filter)'",
        f"INSERT INTO {mapping} VALUES {rows}",
        f"CREATE OR REPLACE FUNCTION {db}.mask_name(name STRING) RETURNS STRING "
        f"RETURN {mask_body('name', privileged(owner, PII_GROUP))}",
        f"CREATE OR REPLACE FUNCTION {db}.city_filter(row_city STRING) RETURNS BOOLEAN "
        f"RETURN {city_rule}",
    ]
    stmts += [f"ALTER TABLE {db}.{t} ALTER COLUMN {c} SET MASK {db}.mask_name" for t, c in MASKED_COLUMNS.items()]
    stmts += [f"ALTER TABLE {db}.{t} SET ROW FILTER {db}.city_filter ON ({c})" for t, c in ROW_FILTERS.items()]
    stmts += [f"ALTER TABLE {db}.{t} ALTER COLUMN {c} SET TAGS ('pii' = {_q(kind)})"
              for t, cols in PII_TAGS.items() for c, kind in cols.items()]
    return stmts
