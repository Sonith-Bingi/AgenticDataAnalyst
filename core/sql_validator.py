import sqlglot
from sqlglot import exp

FORBIDDEN_EXPRESSIONS = (
    exp.Insert, exp.Update, exp.Delete, exp.Drop, exp.Alter,
    exp.Create, exp.Grant, exp.Command,
)


class SQLValidator:
    @staticmethod
    def validate_and_qualify(sql: str, table_map: dict, max_rows: int = 1000, dialect: str = "spark") -> str:
        """
        Parses `sql`, rejects anything other than a single read-only SELECT,
        rewrites logical table names to their physical names, and caps the
        result size with a LIMIT clause.

        `table_map` is logical_name -> physical_table_name, so a query can
        only ever touch tables that were actually registered (a query can't
        reference a table someone hallucinated or never uploaded, since
        it's simply not in the map) -- this is what stops a made-up or
        unregistered table name from ever reaching Spark, not just a prompt
        instruction.

        Raises ValueError if the query is unsafe, malformed, or references a
        table outside `table_map`.
        """
        try:
            statements = [s for s in sqlglot.parse(sql, read=dialect) if s is not None]
        except Exception as e:
            raise ValueError(f"Could not parse SQL: {e}")

        if len(statements) != 1:
            raise ValueError("Only a single SELECT statement is allowed.")

        tree = statements[0]
        if not isinstance(tree, exp.Select):
            raise ValueError("Only SELECT queries are allowed.")

        for node in tree.walk():
            if isinstance(node, FORBIDDEN_EXPRESSIONS):
                raise ValueError(f"'{type(node).__name__}' is not allowed in analyst queries.")

        cte_names = {cte.alias_or_name for cte in tree.find_all(exp.CTE)}
        for table in tree.find_all(exp.Table):
            logical_name = table.name
            if logical_name in cte_names:
                continue
            if logical_name not in table_map:
                raise ValueError(
                    f"Unknown table '{logical_name}'. Available tables: {', '.join(table_map) or '(none uploaded)'}"
                )
            table.set("this", exp.to_identifier(table_map[logical_name]))
            table.set("db", None)
            table.set("catalog", None)

        existing_limit = tree.args.get("limit")
        if existing_limit is None:
            tree = tree.limit(max_rows)
        else:
            try:
                requested = int(existing_limit.expression.this)
                if requested > max_rows:
                    tree.set("limit", exp.Limit(expression=exp.Literal.number(max_rows)))
            except Exception:
                tree.set("limit", exp.Limit(expression=exp.Literal.number(max_rows)))

        return tree.sql(dialect=dialect)

    @staticmethod
    def get_columns(sql: str) -> set:
        try:
            parsed = sqlglot.parse_one(sql)
            return {col.name for col in parsed.find_all(sqlglot.exp.Column)}
        except Exception:
            return set()
