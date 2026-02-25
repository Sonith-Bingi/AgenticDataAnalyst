import sqlglot

class SQLValidator:
    @staticmethod
    def is_safe_query(sql: str) -> bool:
        try:
            parsed = sqlglot.parse_one(sql)
            # Only allow SELECT root node
            if parsed and parsed.key.upper() == "SELECT":
                # Check for forbidden statements in AST
                forbidden = {"INSERT", "UPDATE", "DELETE", "DROP", "ALTER", "TRUNCATE", "GRANT"}
                for node in parsed.walk():
                    if node.key.upper() in forbidden:
                        return False
                return True
            return False
        except Exception:
            return False

    @staticmethod
    def get_columns(sql: str) -> set:
        try:
            parsed = sqlglot.parse_one(sql)
            return {col.name for col in parsed.find_all(sqlglot.exp.Column)}
        except Exception:
            return set()
