"""Conservative read-only boundary; database credentials must also be read-only."""
import sqlparse
from sqlparse import tokens as T


def require_read_only(sql):
    if not isinstance(sql, str) or len(sql) > 50000:
        raise ValueError('Invalid SQL')
    statements = [s for s in sqlparse.parse(sql) if str(s).strip()]
    if len(statements) != 1 or statements[0].get_type() != 'SELECT':
        raise ValueError('Exactly one SELECT query is required')
    for token in statements[0].flatten():
        if token.ttype in T.Keyword.DDL or (token.ttype in T.Keyword.DML and token.normalized != 'SELECT'):
            raise ValueError('Mutating SQL is prohibited')
        if token.ttype in T.Keyword and token.normalized in ('INTO', 'FOR UPDATE', 'CALL', 'EXECUTE'):
            raise ValueError('Mutating SQL is prohibited')
    return sql
