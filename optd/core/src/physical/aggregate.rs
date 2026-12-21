use super::{AggregateStage, Execution};
use crate::{AggregateExpr, Aggregation, Column, ColumnData, OperatorData, QueryContext};
use arrow_schema::DataType;

/// A transition state bound to one aggregate call and its original result.
/// The transport type need not match the result type (for example, AVG).
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AggregateState {
    column: Column,
    ty: DataType,
    aggregate: AggregateExpr,
    output: Column,
}

/// Invalid wiring of partial and final aggregate expressions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateStateError {
    InvalidStage,
    InvalidColumn(Column),
    MissingPartial,
    MismatchedState(Column),
}

impl std::fmt::Display for AggregateStateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidStage => f.write_str("aggregate expression does not match its stage"),
            Self::InvalidColumn(column) => write!(f, "invalid aggregate state binding at {column}"),
            Self::MissingPartial => {
                f.write_str("final aggregation requires a matching partial aggregation")
            }
            Self::MismatchedState(column) => {
                write!(f, "aggregate state {column} does not match the producer")
            }
        }
    }
}

impl std::error::Error for AggregateStateError {}

impl AggregateState {
    /// Allocates a fresh state column. The target planner supplies the supported
    /// transition type and decides whether this call can be split.
    pub fn new(
        ctx: &mut QueryContext,
        output: Column,
        aggregate: AggregateExpr,
        ty: DataType,
    ) -> Result<Self, AggregateStateError> {
        if matches!(
            aggregate,
            AggregateExpr::Partial(_) | AggregateExpr::Final(_)
        ) {
            return Err(AggregateStateError::InvalidStage);
        }
        let name = format!("{}_state", output.get(ctx).name);
        let column = ColumnData::new(name, ty.clone()).add(ctx);
        Ok(Self {
            column,
            ty,
            aggregate,
            output,
        })
    }

    /// Column exchanged between stages, including across a gather.
    pub fn column(&self) -> Column {
        self.column
    }

    /// Original call, including the argument expression and DISTINCT flag.
    pub fn aggregate(&self) -> &AggregateExpr {
        &self.aggregate
    }

    /// Original scalar result, emitted only by the final stage.
    pub fn output(&self) -> Column {
        self.output
    }

    /// The producer reads the original arguments and emits the state.
    pub fn partial(&self) -> (Column, AggregateExpr) {
        (self.column, AggregateExpr::Partial(Box::new(self.clone())))
    }

    /// The consumer reads only the state, not the original arguments.
    pub fn finalize(&self) -> (Column, AggregateExpr) {
        (self.output, AggregateExpr::Final(Box::new(self.clone())))
    }
}

impl Aggregation {
    /// Physical sorts reorder whole rows. At most one gather may transport
    /// those rows between the partial and final stages.
    pub(crate) fn partial_producer(
        ctx: &QueryContext,
        mut input: crate::Operator,
    ) -> Option<&Self> {
        let mut gathered = false;
        // Bound the walk even if a malformed snapshot contains a cycle.
        for _ in 0..ctx.operator_count() {
            input = match ctx.operators.get(input.0)? {
                OperatorData::Aggregation(agg) => {
                    return matches!(agg.execution, Execution::Physical { method, .. } if method.stage == AggregateStage::Partial)
                        .then_some(agg);
                }
                OperatorData::Sort(sort)
                    if matches!(sort.execution, Execution::Physical { .. }) =>
                {
                    sort.input
                }
                OperatorData::Gather(crate::Gather { input, .. })
                | OperatorData::GatherMerge(crate::GatherMerge { input, .. })
                    if !gathered =>
                {
                    gathered = true;
                    *input
                }
                _ => return None,
            };
        }
        None
    }

    /// Checks stage, schema and signature bindings on a proposed or stored node.
    pub fn validate_states(&self, ctx: &QueryContext) -> Result<(), AggregateStateError> {
        let stage = match self.execution {
            Execution::Logical => AggregateStage::Single,
            Execution::Physical { method, .. } => method.stage,
        };
        let mut states = std::collections::HashMap::new();
        for (column, expr) in &self.aggregates {
            let state = match (stage, expr) {
                (AggregateStage::Single, AggregateExpr::CountStar | AggregateExpr::Func { .. }) => {
                    continue;
                }
                (AggregateStage::Partial, AggregateExpr::Partial(state))
                    if *column == state.column =>
                {
                    state
                }
                (AggregateStage::Final, AggregateExpr::Final(state)) if *column == state.output => {
                    state
                }
                _ => return Err(AggregateStateError::InvalidStage),
            };
            if state.column == state.output
                || ctx.columns.get(state.column.0).map(|column| &column.ty) != Some(&state.ty)
                || states.insert(state.column, state).is_some()
                || matches!(
                    state.aggregate,
                    AggregateExpr::Partial(_) | AggregateExpr::Final(_)
                )
            {
                return Err(AggregateStateError::InvalidColumn(state.column));
            }
        }
        if stage != AggregateStage::Final {
            return Ok(());
        }
        let partial =
            Self::partial_producer(ctx, self.input).ok_or(AggregateStateError::MissingPartial)?;
        if partial.keys != self.keys || partial.aggregates.len() != self.aggregates.len() {
            return Err(AggregateStateError::MissingPartial);
        }
        partial.validate_states(ctx)?;
        for (column, producer) in &partial.aggregates {
            if let AggregateExpr::Partial(state) = producer
                && states.remove(column) != Some(state)
            {
                return Err(AggregateStateError::MismatchedState(*column));
            }
        }
        Ok(())
    }
}
