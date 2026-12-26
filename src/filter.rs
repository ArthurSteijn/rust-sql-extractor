//! Safe SQL WHERE-predicate parser and compiler.
//!
//! Prevents T-SQL statement stacking (e.g. `WHERE 1=1 DROP TABLE ...`) and
//! arbitrary function/subquery injection in user-supplied `custom_filter` strings.

use crate::connectors::SqlDialect;
use crate::connectors::mssql_dialect::MSSQL_DIALECT;
use anyhow::{Result, bail};

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Ident(String),
    Keyword(String),
    Number(String),
    Str(String),
    Op(String),
    LParen,
    RParen,
    Comma,
}

#[derive(Debug, Clone, PartialEq)]
enum Literal {
    Number(String),
    Str(String),
    Bool(bool),
}

#[derive(Debug, Clone, PartialEq)]
enum Expr {
    Or(Box<Expr>, Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
    Comparison {
        column: String,
        op: String,
        value: Literal,
    },
    IsNull {
        column: String,
        negated: bool,
    },
    InList {
        column: String,
        negated: bool,
        values: Vec<Literal>,
    },
    Between {
        column: String,
        negated: bool,
        low: Literal,
        high: Literal,
    },
    Like {
        column: String,
        negated: bool,
        pattern: String,
    },
}

const KEYWORDS: &[&str] = &[
    "AND", "OR", "NOT", "IS", "NULL", "IN", "BETWEEN", "LIKE", "TRUE", "FALSE",
];

fn tokenize(input: &str) -> Result<Vec<Token>> {
    if input.contains('\0') {
        bail!("Custom filter cannot contain null bytes");
    }

    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;
    let mut tokens = Vec::new();

    while i < chars.len() {
        let ch = chars[i];
        if ch.is_whitespace() {
            i += 1;
            continue;
        }

        // Reject comments and statement terminators explicitly
        if ch == ';' {
            bail!("Custom filter cannot contain semicolons");
        }
        if ch == '-' && i + 1 < chars.len() && chars[i + 1] == '-' {
            bail!("Custom filter cannot contain SQL line comments");
        }
        if ch == '/' && i + 1 < chars.len() && chars[i + 1] == '*' {
            bail!("Custom filter cannot contain SQL block comments");
        }
        if ch == '*' && i + 1 < chars.len() && chars[i + 1] == '/' {
            bail!("Custom filter cannot contain SQL block comments");
        }

        match ch {
            '(' => {
                tokens.push(Token::LParen);
                i += 1;
            }
            ')' => {
                tokens.push(Token::RParen);
                i += 1;
            }
            ',' => {
                tokens.push(Token::Comma);
                i += 1;
            }
            '=' => {
                tokens.push(Token::Op("=".to_string()));
                i += 1;
            }
            '!' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Op("!=".to_string()));
                    i += 2;
                } else {
                    bail!("Unexpected character '!' in custom filter");
                }
            }
            '<' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Op("<=".to_string()));
                    i += 2;
                } else if i + 1 < chars.len() && chars[i + 1] == '>' {
                    tokens.push(Token::Op("<>".to_string()));
                    i += 2;
                } else {
                    tokens.push(Token::Op("<".to_string()));
                    i += 1;
                }
            }
            '>' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Op(">=".to_string()));
                    i += 2;
                } else {
                    tokens.push(Token::Op(">".to_string()));
                    i += 1;
                }
            }
            '\'' => {
                i += 1;
                let mut val = String::new();
                let mut closed = false;
                while i < chars.len() {
                    if chars[i] == '\'' {
                        if i + 1 < chars.len() && chars[i + 1] == '\'' {
                            val.push('\'');
                            i += 2;
                        } else {
                            closed = true;
                            i += 1;
                            break;
                        }
                    } else {
                        val.push(chars[i]);
                        i += 1;
                    }
                }
                if !closed {
                    bail!("Unterminated string literal in custom filter");
                }
                tokens.push(Token::Str(val));
            }
            '[' => {
                i += 1;
                let mut ident = String::new();
                let mut closed = false;
                while i < chars.len() {
                    if chars[i] == ']' {
                        if i + 1 < chars.len() && chars[i + 1] == ']' {
                            ident.push(']');
                            i += 2;
                        } else {
                            closed = true;
                            i += 1;
                            break;
                        }
                    } else {
                        ident.push(chars[i]);
                        i += 1;
                    }
                }
                if !closed || ident.trim().is_empty() {
                    bail!("Invalid bracketed column identifier in custom filter");
                }
                tokens.push(Token::Ident(ident));
            }
            '"' => {
                i += 1;
                let mut ident = String::new();
                let mut closed = false;
                while i < chars.len() {
                    if chars[i] == '"' {
                        if i + 1 < chars.len() && chars[i + 1] == '"' {
                            ident.push('"');
                            i += 2;
                        } else {
                            closed = true;
                            i += 1;
                            break;
                        }
                    } else {
                        ident.push(chars[i]);
                        i += 1;
                    }
                }
                if !closed || ident.trim().is_empty() {
                    bail!("Invalid double-quoted column identifier in custom filter");
                }
                tokens.push(Token::Ident(ident));
            }
            '`' => {
                i += 1;
                let mut ident = String::new();
                let mut closed = false;
                while i < chars.len() {
                    if chars[i] == '`' {
                        if i + 1 < chars.len() && chars[i + 1] == '`' {
                            ident.push('`');
                            i += 2;
                        } else {
                            closed = true;
                            i += 1;
                            break;
                        }
                    } else {
                        ident.push(chars[i]);
                        i += 1;
                    }
                }
                if !closed || ident.trim().is_empty() {
                    bail!("Invalid backtick-quoted column identifier in custom filter");
                }
                tokens.push(Token::Ident(ident));
            }
            c if c.is_ascii_digit()
                || (c == '-' && i + 1 < chars.len() && chars[i + 1].is_ascii_digit()) =>
            {
                let start = i;
                if c == '-' {
                    i += 1;
                }
                while i < chars.len() && chars[i].is_ascii_digit() {
                    i += 1;
                }
                if i < chars.len() && chars[i] == '.' {
                    i += 1;
                    if i >= chars.len() || !chars[i].is_ascii_digit() {
                        bail!("Invalid decimal literal in custom filter");
                    }
                    while i < chars.len() && chars[i].is_ascii_digit() {
                        i += 1;
                    }
                }
                // Reject trailing identifier characters like `123abc`
                if i < chars.len() && (chars[i].is_ascii_alphabetic() || chars[i] == '_') {
                    bail!("Invalid numeric literal in custom filter");
                }
                let num: String = chars[start..i].iter().collect();
                tokens.push(Token::Number(num));
            }
            c if c.is_ascii_alphabetic() || c == '_' => {
                let start = i;
                while i < chars.len() && (chars[i].is_ascii_alphanumeric() || chars[i] == '_') {
                    i += 1;
                }
                let word: String = chars[start..i].iter().collect();
                let upper = word.to_ascii_uppercase();
                if KEYWORDS.contains(&upper.as_str()) {
                    tokens.push(Token::Keyword(upper));
                } else {
                    tokens.push(Token::Ident(word));
                }
            }
            other => {
                bail!("Unexpected character '{}' in custom filter", other);
            }
        }
    }

    Ok(tokens)
}

struct Parser<'a> {
    tokens: &'a [Token],
    pos: usize,
}

impl<'a> Parser<'a> {
    fn new(tokens: &'a [Token]) -> Self {
        Self { tokens, pos: 0 }
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<&Token> {
        let tok = self.tokens.get(self.pos);
        if tok.is_some() {
            self.pos += 1;
        }
        tok
    }

    fn matches_keyword(&self, kw: &str) -> bool {
        matches!(self.peek(), Some(Token::Keyword(k)) if k == kw)
    }

    fn parse_expr(&mut self) -> Result<Expr> {
        self.parse_or()
    }

    fn parse_or(&mut self) -> Result<Expr> {
        let mut expr = self.parse_and()?;
        while self.matches_keyword("OR") {
            self.next();
            let rhs = self.parse_and()?;
            expr = Expr::Or(Box::new(expr), Box::new(rhs));
        }
        Ok(expr)
    }

    fn parse_and(&mut self) -> Result<Expr> {
        let mut expr = self.parse_not()?;
        while self.matches_keyword("AND") {
            self.next();
            let rhs = self.parse_not()?;
            expr = Expr::And(Box::new(expr), Box::new(rhs));
        }
        Ok(expr)
    }

    fn parse_not(&mut self) -> Result<Expr> {
        if self.matches_keyword("NOT") {
            self.next();
            let inner = self.parse_not()?;
            return Ok(Expr::Not(Box::new(inner)));
        }
        self.parse_primary()
    }

    fn parse_primary(&mut self) -> Result<Expr> {
        if matches!(self.peek(), Some(Token::LParen)) {
            self.next();
            let expr = self.parse_expr()?;
            if !matches!(self.next(), Some(Token::RParen)) {
                bail!("Expected closing ')' in custom filter");
            }
            return Ok(expr);
        }
        self.parse_comparison()
    }

    fn parse_comparison(&mut self) -> Result<Expr> {
        let column = match self.next() {
            Some(Token::Ident(name)) => name.clone(),
            Some(other) => bail!(
                "Expected column name on left-hand side of predicate, found {:?}",
                other
            ),
            None => bail!("Unexpected end of custom filter"),
        };

        // Disallow function calls like `COUNT(*)` or `EXEC(...)`
        if matches!(self.peek(), Some(Token::LParen)) {
            bail!(
                "Function calls are not allowed in custom filters (near '{}')",
                column
            );
        }

        if self.matches_keyword("IS") {
            self.next();
            let negated = if self.matches_keyword("NOT") {
                self.next();
                true
            } else {
                false
            };
            if !self.matches_keyword("NULL") {
                bail!("Expected NULL after IS [NOT] in custom filter");
            }
            self.next();
            return Ok(Expr::IsNull { column, negated });
        }

        let negated = if self.matches_keyword("NOT") {
            self.next();
            true
        } else {
            false
        };

        if self.matches_keyword("IN") {
            self.next();
            if !matches!(self.next(), Some(Token::LParen)) {
                bail!("Expected '(' after IN in custom filter");
            }
            let mut values = Vec::new();
            loop {
                values.push(self.parse_literal()?);
                match self.peek() {
                    Some(Token::Comma) => {
                        self.next();
                    }
                    Some(Token::RParen) => {
                        self.next();
                        break;
                    }
                    _ => bail!("Expected ',' or ')' inside IN list"),
                }
            }
            return Ok(Expr::InList {
                column,
                negated,
                values,
            });
        }

        if self.matches_keyword("BETWEEN") {
            self.next();
            let low = self.parse_literal()?;
            if !self.matches_keyword("AND") {
                bail!("Expected AND inside BETWEEN expression");
            }
            self.next();
            let high = self.parse_literal()?;
            return Ok(Expr::Between {
                column,
                negated,
                low,
                high,
            });
        }

        if self.matches_keyword("LIKE") {
            self.next();
            let pattern = match self.next() {
                Some(Token::Str(s)) => s.clone(),
                _ => bail!("Expected string pattern after LIKE"),
            };
            return Ok(Expr::Like {
                column,
                negated,
                pattern,
            });
        }

        if negated {
            bail!("Unexpected NOT before comparison operator");
        }

        let op = match self.next() {
            Some(Token::Op(op)) => op.clone(),
            other => bail!(
                "Expected comparison operator after '{}', found {:?}",
                column,
                other
            ),
        };
        let value = self.parse_literal()?;
        Ok(Expr::Comparison { column, op, value })
    }

    fn parse_literal(&mut self) -> Result<Literal> {
        match self.next() {
            Some(Token::Number(n)) => Ok(Literal::Number(n.clone())),
            Some(Token::Str(s)) => Ok(Literal::Str(s.clone())),
            Some(Token::Keyword(k)) if k == "TRUE" => Ok(Literal::Bool(true)),
            Some(Token::Keyword(k)) if k == "FALSE" => Ok(Literal::Bool(false)),
            other => bail!(
                "Expected scalar literal in custom filter, found {:?}",
                other
            ),
        }
    }
}

fn compile_literal(lit: &Literal, dialect: &dyn SqlDialect) -> Result<String> {
    match lit {
        Literal::Number(n) => Ok(n.clone()),
        Literal::Str(s) => dialect.escape_string_literal(s),
        Literal::Bool(b) => Ok(dialect.format_bool_literal(*b).to_string()),
    }
}

fn resolve_column<'a>(col: &'a str, allowed_columns: Option<&'a [String]>) -> Result<&'a str> {
    if let Some(cols) = allowed_columns
        && !cols.is_empty()
    {
        return cols
            .iter()
            .find(|c| c.eq_ignore_ascii_case(col))
            .map(|c| c.as_str())
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Unknown column '{}' in custom filter (not in table schema)",
                    col
                )
            });
    }
    Ok(col)
}

fn compile_expr(
    expr: &Expr,
    allowed_columns: Option<&[String]>,
    dialect: &dyn SqlDialect,
) -> Result<String> {
    match expr {
        Expr::Or(l, r) => Ok(format!(
            "({} OR {})",
            compile_expr(l, allowed_columns, dialect)?,
            compile_expr(r, allowed_columns, dialect)?
        )),
        Expr::And(l, r) => Ok(format!(
            "({} AND {})",
            compile_expr(l, allowed_columns, dialect)?,
            compile_expr(r, allowed_columns, dialect)?
        )),
        Expr::Not(inner) => Ok(format!(
            "NOT ({})",
            compile_expr(inner, allowed_columns, dialect)?
        )),
        Expr::Comparison { column, op, value } => {
            let resolved = resolve_column(column, allowed_columns)?;
            let qcol = dialect.quote_identifier(resolved)?;
            let qlit = compile_literal(value, dialect)?;
            Ok(format!("{} {} {}", qcol, op, qlit))
        }
        Expr::IsNull { column, negated } => {
            let resolved = resolve_column(column, allowed_columns)?;
            let qcol = dialect.quote_identifier(resolved)?;
            if *negated {
                Ok(format!("{} IS NOT NULL", qcol))
            } else {
                Ok(format!("{} IS NULL", qcol))
            }
        }
        Expr::InList {
            column,
            negated,
            values,
        } => {
            let resolved = resolve_column(column, allowed_columns)?;
            let qcol = dialect.quote_identifier(resolved)?;
            let compiled: Result<Vec<String>> =
                values.iter().map(|v| compile_literal(v, dialect)).collect();
            let op = if *negated { "NOT IN" } else { "IN" };
            Ok(format!("{} {} ({})", qcol, op, compiled?.join(", ")))
        }
        Expr::Between {
            column,
            negated,
            low,
            high,
        } => {
            let resolved = resolve_column(column, allowed_columns)?;
            let qcol = dialect.quote_identifier(resolved)?;
            let op = if *negated { "NOT BETWEEN" } else { "BETWEEN" };
            Ok(format!(
                "{} {} {} AND {}",
                qcol,
                op,
                compile_literal(low, dialect)?,
                compile_literal(high, dialect)?
            ))
        }
        Expr::Like {
            column,
            negated,
            pattern,
        } => {
            let resolved = resolve_column(column, allowed_columns)?;
            let qcol = dialect.quote_identifier(resolved)?;
            let op = if *negated { "NOT LIKE" } else { "LIKE" };
            Ok(format!(
                "{} {} {}",
                qcol,
                op,
                dialect.escape_string_literal(pattern)?
            ))
        }
    }
}

/// Strip an optional leading `WHERE` keyword (case-insensitive, word-boundary).
fn strip_leading_where(input: &str) -> &str {
    let trimmed = input.trim();
    if trimmed.len() >= 5 && trimmed[..5].eq_ignore_ascii_case("WHERE") {
        let rest = &trimmed[5..];
        if rest.is_empty() || rest.starts_with(char::is_whitespace) {
            return rest.trim();
        }
    }
    trimmed
}

/// Parse, validate, and compile a user-supplied custom filter into a safe `WHERE ...` clause.
///
/// Accepts predicates with or without a leading `WHERE` keyword. Only column-to-literal
/// comparisons (`=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`, `IS [NOT] NULL`, `[NOT] IN`,
/// `[NOT] BETWEEN`, `[NOT] LIKE`) combined with `AND`/`OR`/`NOT` and parentheses are allowed.
pub fn compile_custom_filter(
    input: &str,
    allowed_columns: Option<&[String]>,
    dialect: &dyn SqlDialect,
) -> Result<String> {
    let body = strip_leading_where(input);
    if body.is_empty() {
        bail!("Custom filter predicate cannot be empty");
    }

    let tokens = tokenize(body)?;
    if tokens.is_empty() {
        bail!("Custom filter predicate cannot be empty");
    }

    let mut parser = Parser::new(&tokens);
    let ast = parser.parse_expr()?;
    if parser.peek().is_some() {
        bail!("Unexpected trailing tokens in custom filter");
    }

    let compiled = compile_expr(&ast, allowed_columns, dialect)?;
    Ok(format!("WHERE {}", compiled))
}

/// Validate a custom filter string using the default MSSQL dialect.
pub fn validate_custom_filter(filter: &str) -> Result<()> {
    compile_custom_filter(filter, None, &MSSQL_DIALECT)?;
    Ok(())
}

/// Minimal ANSI/DataFusion dialect used to compile filters against extracted Delta tables.
/// Only the methods needed by the filter compiler are customised; everything else delegates
/// to the MSSQL dialect and is never called by the filter compiler.
struct DataFusionFilterDialect;

impl SqlDialect for DataFusionFilterDialect {
    fn name(&self) -> &'static str {
        "datafusion"
    }
    fn quote_identifier(&self, segment: &str) -> Result<String> {
        if segment.is_empty() || segment.contains('\0') {
            bail!("Invalid identifier in filter");
        }
        Ok(format!("\"{}\"", segment.replace('"', "\"\"")))
    }
    fn quote_table(&self, schema: &str, table: &str) -> Result<String> {
        Ok(format!(
            "{}.{}",
            self.quote_identifier(schema)?,
            self.quote_identifier(table)?
        ))
    }
    fn escape_string_literal(&self, value: &str) -> Result<String> {
        if value.contains('\0') {
            bail!("String literal cannot contain null bytes");
        }
        Ok(format!("'{}'", value.replace('\'', "''")))
    }
    fn format_bool_literal(&self, value: bool) -> &'static str {
        if value { "TRUE" } else { "FALSE" }
    }
    fn format_watermark_literal(
        &self,
        watermark_type: &crate::extraction_advisor::WatermarkType,
        last_value: &serde_json::Value,
    ) -> Result<String> {
        MSSQL_DIALECT.format_watermark_literal(watermark_type, last_value)
    }
    fn build_select_all_query(&self, schema: &str, table: &str, w: Option<&str>) -> Result<String> {
        MSSQL_DIALECT.build_select_all_query(schema, table, w)
    }
    fn build_max_watermark_query(&self, schema: &str, table: &str, column: &str) -> Result<String> {
        MSSQL_DIALECT.build_max_watermark_query(schema, table, column)
    }
    fn build_watermark_extract_query(
        &self,
        schema: &str,
        table: &str,
        column: &str,
        watermark_type: &crate::extraction_advisor::WatermarkType,
        last_value: Option<&serde_json::Value>,
    ) -> Result<String> {
        MSSQL_DIALECT.build_watermark_extract_query(
            schema,
            table,
            column,
            watermark_type,
            last_value,
        )
    }
    fn build_cdc_max_lsn_query(&self) -> Result<String> {
        MSSQL_DIALECT.build_cdc_max_lsn_query()
    }
    fn build_cdc_bounds_query(&self, capture_instance: &str, last_lsn: &str) -> Result<String> {
        MSSQL_DIALECT.build_cdc_bounds_query(capture_instance, last_lsn)
    }
    fn build_cdc_changes_query(
        &self,
        capture_instance: &str,
        from: &str,
        to: &str,
        track_deletes: bool,
    ) -> Result<String> {
        MSSQL_DIALECT.build_cdc_changes_query(capture_instance, from, to, track_deletes)
    }
    fn build_ct_current_version_query(&self) -> Result<String> {
        MSSQL_DIALECT.build_ct_current_version_query()
    }
    fn build_ct_bounds_query(&self, schema: &str, table: &str) -> Result<String> {
        MSSQL_DIALECT.build_ct_bounds_query(schema, table)
    }
    fn build_ct_changes_query(
        &self,
        schema: &str,
        table: &str,
        pk: &[String],
        from_version: i64,
        to_version: i64,
        track_deletes: bool,
    ) -> Result<String> {
        MSSQL_DIALECT.build_ct_changes_query(
            schema,
            table,
            pk,
            from_version,
            to_version,
            track_deletes,
        )
    }
}

/// Compile a user-supplied filter into a safe `WHERE ...` clause for DataFusion (Delta target).
/// Uses the same restricted grammar as [`compile_custom_filter`]; column names are resolved
/// case-insensitively against `allowed_columns` when provided.
pub fn compile_datafusion_filter(
    input: &str,
    allowed_columns: Option<&[String]>,
) -> Result<String> {
    compile_custom_filter(input, allowed_columns, &DataFusionFilterDialect)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compile_simple_and_where_prefixed_filters() {
        assert_eq!(
            compile_custom_filter("WHERE id > 10", None, &MSSQL_DIALECT).unwrap(),
            "WHERE [id] > 10"
        );
        assert_eq!(
            compile_custom_filter("id > 10", None, &MSSQL_DIALECT).unwrap(),
            "WHERE [id] > 10"
        );
    }

    #[test]
    fn test_compile_complex_predicates() {
        let sql = compile_custom_filter(
            "[Status] IN ('Active', 'O''Reilly') AND (Amount >= 100.50 OR DeletedAt IS NULL)",
            None,
            &MSSQL_DIALECT,
        )
        .unwrap();
        assert_eq!(
            sql,
            "WHERE ([Status] IN ('Active', 'O''Reilly') AND ([Amount] >= 100.50 OR [DeletedAt] IS NULL))"
        );

        let between = compile_custom_filter(
            "CreatedDate BETWEEN '2026-01-01' AND '2026-12-31' AND Name NOT LIKE 'test%'",
            None,
            &MSSQL_DIALECT,
        )
        .unwrap();
        assert_eq!(
            between,
            "WHERE ([CreatedDate] BETWEEN '2026-01-01' AND '2026-12-31' AND [Name] NOT LIKE 'test%')"
        );
    }

    #[test]
    fn test_allowed_columns_check() {
        let cols = vec!["Id".to_string(), "Status".to_string()];
        assert_eq!(
            compile_custom_filter("id = 42", Some(&cols), &MSSQL_DIALECT).unwrap(),
            "WHERE [Id] = 42"
        );
        assert!(compile_custom_filter("secret_col = 1", Some(&cols), &MSSQL_DIALECT).is_err());
    }

    #[test]
    fn test_rejects_sql_injection_and_stacking() {
        assert!(validate_custom_filter("WHERE id = 5; DROP TABLE users;").is_err());
        assert!(validate_custom_filter("id = 1 DROP TABLE users").is_err());
        assert!(validate_custom_filter("id = 1 EXEC xp_cmdshell 'whoami'").is_err());
        assert!(validate_custom_filter("WHERE 1=1 DROP TABLE users").is_err());
        assert!(validate_custom_filter("id = (SELECT TOP 1 id FROM sys.tables)").is_err());
        assert!(validate_custom_filter("WAITFOR DELAY '0:0:5'").is_err());
        assert!(validate_custom_filter("WHERE id = 5 -- comment").is_err());
        assert!(validate_custom_filter("WHERE id = 5 /* comment */").is_err());
        assert!(validate_custom_filter("WHERE ").is_err());
    }

    #[test]
    fn test_datafusion_filter_dialect() {
        let cols = vec![
            "CustomerID".to_string(),
            "IsActive".to_string(),
            "Name".to_string(),
        ];
        assert_eq!(
            compile_datafusion_filter(
                "customerid > 10 AND isactive = TRUE AND [Name] LIKE 'O''B%'",
                Some(&cols)
            )
            .unwrap(),
            "WHERE ((\"CustomerID\" > 10 AND \"IsActive\" = TRUE) AND \"Name\" LIKE 'O''B%')"
        );
        assert!(compile_datafusion_filter("x = 1; DROP TABLE t", None).is_err());
        assert!(compile_datafusion_filter("unknown = 1", Some(&cols)).is_err());
    }

    #[test]
    fn test_double_quoted_identifiers_with_postgres_and_mssql_dialects() {
        use crate::connectors::postgres_dialect::POSTGRES_DIALECT;

        let cols = vec!["updated_at".to_string(), "is_active".to_string()];
        let pg_sql = compile_custom_filter(
            r#"WHERE "updated_at" > '2026-01-01' AND "is_active" = TRUE"#,
            Some(&cols),
            &POSTGRES_DIALECT,
        )
        .unwrap();
        assert_eq!(
            pg_sql,
            r#"WHERE ("updated_at" > '2026-01-01' AND "is_active" = TRUE)"#
        );

        let mssql_sql = compile_custom_filter(
            r#"WHERE "updated_at" > '2026-01-01' AND "is_active" = TRUE"#,
            Some(&cols),
            &MSSQL_DIALECT,
        )
        .unwrap();
        assert_eq!(
            mssql_sql,
            "WHERE ([updated_at] > '2026-01-01' AND [is_active] = 1)"
        );

        assert!(compile_custom_filter(r#""unclosed > 1"#, None, &POSTGRES_DIALECT).is_err());
    }

    #[test]
    fn test_backtick_quoted_identifiers_with_mysql_and_postgres_dialects() {
        use crate::connectors::mysql_dialect::MYSQL_DIALECT;
        use crate::connectors::postgres_dialect::POSTGRES_DIALECT;

        let cols = vec!["updated_at".to_string(), "is_active".to_string()];
        let mysql_sql = compile_custom_filter(
            "WHERE `updated_at` > '2026-01-01' AND `is_active` = TRUE",
            Some(&cols),
            &MYSQL_DIALECT,
        )
        .unwrap();
        assert_eq!(
            mysql_sql,
            "WHERE (`updated_at` > '2026-01-01' AND `is_active` = TRUE)"
        );

        let pg_sql = compile_custom_filter(
            "WHERE `updated_at` > '2026-01-01'",
            Some(&cols),
            &POSTGRES_DIALECT,
        )
        .unwrap();
        assert_eq!(pg_sql, r#"WHERE "updated_at" > '2026-01-01'"#);

        assert!(compile_custom_filter("`unclosed > 1", None, &MYSQL_DIALECT).is_err());
    }

    #[test]
    fn test_oracle_dialect_filter_compilation() {
        use crate::connectors::oracle_dialect::ORACLE_DIALECT;

        let sql = compile_custom_filter(
            "WHERE status = 'OPEN' AND is_active = true",
            None,
            &ORACLE_DIALECT,
        )
        .unwrap();
        assert_eq!(sql, r#"WHERE ("status" = 'OPEN' AND "is_active" = 1)"#);
    }
}
