//! Recognize typed constants for estimation without rewriting executable expressions.
use crate::{BinaryOp, Column, Expr, ExprData, QueryContext, ScalarValue};
use arrow_schema::DataType;
use chrono::NaiveDate;
use std::borrow::Cow;

pub(super) fn column_literal(
    op: BinaryOp,
    left: Expr,
    right: Expr,
    ctx: &QueryContext,
) -> Option<(Column, Cow<'_, ScalarValue>, BinaryOp)> {
    let (column, constant, op) = match (left.get(ctx), right.get(ctx)) {
        (ExprData::ColumnRef(column), constant) => (*column, constant, op),
        (constant, ExprData::ColumnRef(column)) => {
            let reversed = match op {
                BinaryOp::Lt => BinaryOp::Gt,
                BinaryOp::LtEq => BinaryOp::GtEq,
                BinaryOp::Gt => BinaryOp::Lt,
                BinaryOp::GtEq => BinaryOp::LtEq,
                _ => op,
            };
            (*column, constant, reversed)
        }
        _ => return None,
    };
    let literal = match constant {
        ExprData::Literal(value) => Cow::Borrowed(value),
        ExprData::Cast {
            expr,
            ty: DataType::Date32,
        } if ctx.column(column).ty == DataType::Date32 => {
            Cow::Owned(ScalarValue::Date32(date32_from_iso_literal(*expr, ctx)?))
        }
        _ => return None,
    };
    Some((column, literal, op))
}

/// Return the Date32 value of an unambiguous ISO string literal.
pub(crate) fn date32_from_iso_literal(expr: Expr, ctx: &QueryContext) -> Option<i32> {
    let ExprData::Literal(ScalarValue::Utf8(text)) = expr.get(ctx) else {
        return None;
    };
    // Chrono also accepts signed years, whitespace and unpadded dates.
    if text.len() != 10
        || text.starts_with("0000")
        || !text.bytes().enumerate().all(|(i, b)| match i {
            4 | 7 => b == b'-',
            _ => b.is_ascii_digit(),
        })
    {
        return None;
    }
    Some(text.parse::<NaiveDate>().ok()?.to_epoch_days())
}
