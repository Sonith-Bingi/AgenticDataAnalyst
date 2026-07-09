import pytest

from core.sql_validator import SQLValidator

TABLE_MAP = {"customers": "t_abc123__customers", "invoices": "t_abc123__invoices"}


def test_simple_select_is_qualified_and_limited():
    sql = SQLValidator.validate_and_qualify("SELECT * FROM customers", TABLE_MAP, max_rows=1000)
    assert "t_abc123__customers" in sql
    assert "LIMIT 1000" in sql


def test_join_qualifies_both_tables():
    sql = SQLValidator.validate_and_qualify(
        "SELECT c.Name, i.Total FROM customers c JOIN invoices i ON c.Id = i.CustomerId",
        TABLE_MAP, max_rows=1000,
    )
    assert "t_abc123__customers" in sql
    assert "t_abc123__invoices" in sql


def test_self_join_qualifies_both_references():
    sql = SQLValidator.validate_and_qualify(
        "SELECT a.Id FROM customers a JOIN customers b ON a.Id = b.Id",
        TABLE_MAP, max_rows=1000,
    )
    assert sql.count("t_abc123__customers") == 2


def test_cte_name_is_not_treated_as_a_real_table():
    sql = SQLValidator.validate_and_qualify(
        "WITH recent AS (SELECT * FROM invoices) SELECT * FROM recent",
        TABLE_MAP, max_rows=1000,
    )
    assert "t_abc123__invoices" in sql
    assert "recent" in sql  # the CTE's own name is untouched


def test_multi_statement_injection_rejected():
    with pytest.raises(ValueError):
        SQLValidator.validate_and_qualify(
            "SELECT * FROM customers; DROP TABLE customers;", TABLE_MAP, max_rows=1000,
        )


@pytest.mark.parametrize("sql", [
    "DROP TABLE customers",
    "DELETE FROM customers",
    "UPDATE customers SET Name = 'x'",
    "INSERT INTO customers VALUES (1)",
    "ALTER TABLE customers ADD COLUMN x INT",
])
def test_write_statements_rejected(sql):
    with pytest.raises(ValueError):
        SQLValidator.validate_and_qualify(sql, TABLE_MAP, max_rows=1000)


def test_unknown_table_rejected():
    with pytest.raises(ValueError, match="Unknown table"):
        SQLValidator.validate_and_qualify(
            "SELECT * FROM other_tenants_secret_table", TABLE_MAP, max_rows=1000,
        )


def test_cross_tenant_physical_table_name_rejected():
    """A query referencing another tenant's physical table name directly
    (not just their logical name) must still be rejected -- the caller's
    table_map is the only source of truth for what's queryable."""
    with pytest.raises(ValueError):
        SQLValidator.validate_and_qualify(
            "SELECT * FROM t_other_tenant__customers", TABLE_MAP, max_rows=1000,
        )


def test_existing_limit_is_clamped_down_not_up():
    sql = SQLValidator.validate_and_qualify(
        "SELECT * FROM customers LIMIT 999999", TABLE_MAP, max_rows=50,
    )
    assert "LIMIT 50" in sql


def test_existing_limit_below_max_is_preserved():
    sql = SQLValidator.validate_and_qualify(
        "SELECT * FROM customers LIMIT 5", TABLE_MAP, max_rows=1000,
    )
    assert "LIMIT 5" in sql


def test_unparseable_sql_rejected():
    with pytest.raises(ValueError):
        SQLValidator.validate_and_qualify("this is not sql at all {{{", TABLE_MAP, max_rows=1000)


def test_empty_table_map_rejects_everything():
    with pytest.raises(ValueError):
        SQLValidator.validate_and_qualify("SELECT * FROM customers", {}, max_rows=1000)
