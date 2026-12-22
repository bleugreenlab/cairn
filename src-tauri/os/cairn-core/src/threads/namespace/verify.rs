use cairn_db::storage::{DbError, DbResult};
use turso_ast::*;
use turso_parser::parser::Parser;

use super::{
    hidden_column, pure_function, rowid_name, sql_text, Mode, Object, ObjectKind, Starter,
};

pub(super) struct VerifiedSql<'a>(&'a str);

impl<'a> VerifiedSql<'a> {
    pub(super) fn as_str(&self) -> &'a str {
        self.0
    }
}

pub(super) fn verify<'a>(
    sql: &'a str,
    mode: Mode,
    tenant: &str,
    objects: &[Object],
) -> DbResult<VerifiedSql<'a>> {
    let mut parser = Parser::new(sql.as_bytes());
    let Some(Cmd::Stmt(stmt)) = parser.next_cmd().map_err(|_| rejection())? else {
        return Err(rejection());
    };
    if parser.next_cmd().map_err(|_| rejection())?.is_some() {
        return Err(rejection());
    }
    Proof { tenant, objects }.statement(&stmt, mode)?;
    Ok(VerifiedSql(sql))
}

fn rejection() -> DbError {
    DbError::internal("thread SQL did not pass independent scope verification")
}

fn require(holds: bool) -> DbResult<()> {
    if holds {
        Ok(())
    } else {
        Err(rejection())
    }
}

#[derive(Clone, Default)]
struct Lexical<'a> {
    ctes: Vec<&'a Name>,
    raw_starter: Option<&'a Name>,
    trigger: bool,
}

struct Proof<'a> {
    tenant: &'a str,
    objects: &'a [Object],
}

fn main(name: &QualifiedName) -> bool {
    name.namespace
        .as_ref()
        .is_some_and(|schema| schema.as_str().eq_ignore_ascii_case("main"))
}

fn eq(name: &Name, expected: &str) -> bool {
    name.as_str().eq_ignore_ascii_case(expected)
}

fn exposes_alias(from: &FromClause, expected: &str) -> bool {
    std::iter::once(from.select.as_ref())
        .chain(from.joins.iter().map(|join| join.table.as_ref()))
        .any(|source| match source {
            SelectTable::Table(name, alias, _) | SelectTable::TableCall(name, _, alias) => {
                let visible = alias
                    .as_ref()
                    .map(As::name)
                    .or(name.alias.as_ref())
                    .unwrap_or(&name.name);
                eq(visible, expected)
            }
            SelectTable::Select { alias, .. } | SelectTable::Sub(_, alias @ Some(_)) => alias
                .as_ref()
                .is_some_and(|alias| eq(alias.name(), expected)),
            SelectTable::Sub(from, None) => exposes_alias(from, expected),
        })
}

fn bare(expr: &Expr, expected: &str) -> bool {
    matches!(expr, Expr::Id(name) | Expr::Name(name) if eq(name, expected))
}

impl Proof<'_> {
    fn object(&self, physical: &Name, kinds: &[ObjectKind]) -> DbResult<&Object> {
        self.objects
            .iter()
            .find(|object| kinds.contains(&object.kind) && eq(physical, &object.physical_name()))
            .ok_or_else(rejection)
    }

    fn tenant(&self, expr: &Expr) -> bool {
        matches!(expr, Expr::Literal(Literal::String(value)) if *value == sql_text(self.tenant))
    }

    fn read_reference(&self, name: &QualifiedName, scope: &Lexical) -> DbResult<Option<&Object>> {
        if name.namespace.is_none()
            && scope
                .ctes
                .iter()
                .rev()
                .any(|cte| eq(cte, name.name.as_str()))
        {
            return Ok(None);
        }
        require(main(name))?;
        self.object(&name.name, &[ObjectKind::Table, ObjectKind::View])
            .map(Some)
    }

    fn starter_read(&self, select: &Select) -> bool {
        if select.with.is_some()
            || !select.body.compounds.is_empty()
            || !select.order_by.is_empty()
            || select.limit.is_some()
        {
            return false;
        }
        let OneSelect::Select {
            distinctness: None,
            columns,
            from: Some(FromClause { select, joins }),
            where_clause: Some(guard),
            group_by: None,
            window_clause,
        } = &select.body.select
        else {
            return false;
        };
        let SelectTable::Table(table, None, None) = select.as_ref() else {
            return false;
        };
        let Some(starter) = Starter::from_physical(table.name.as_str()) else {
            return false;
        };
        joins.is_empty() && window_clause.is_empty() && main(table) && table.alias.is_none()
            && columns.len() == starter.columns().len()
            && columns.iter().zip(starter.columns()).all(|(column, expected)| {
                matches!(column, ResultColumn::Expr(expr, alias)
                    if bare(expr, expected) && alias.as_ref().is_none_or(|alias| !alias.is_explicit()))
            })
            && matches!(guard.as_ref(),
                Expr::Binary(left, Operator::Equals, right)
                    if bare(left, "thread_id") && self.tenant(right))
    }

    fn statement(&self, stmt: &Stmt, mode: Mode) -> DbResult<()> {
        let scope = Lexical::default();
        match (mode, stmt) {
            (Mode::Read, Stmt::Select(select)) => self.select(select, &scope),
            (Mode::Write, Stmt::Update(update)) => self.verify_update(update, &scope),
            (
                Mode::Write,
                Stmt::Delete {
                    with,
                    tbl_name,
                    indexed,
                    where_clause,
                    returning,
                    truncate,
                },
            ) => {
                require(!truncate)?;
                self.verify_delete(
                    with.as_ref(),
                    tbl_name,
                    indexed.as_ref(),
                    where_clause.as_deref(),
                    returning,
                    &scope,
                )
            }
            (
                Mode::Write | Mode::GeneratedInsert { .. },
                Stmt::Insert {
                    with,
                    or_conflict,
                    tbl_name,
                    columns,
                    body,
                    returning,
                    overriding_system_value,
                },
            ) => {
                require(!overriding_system_value && *or_conflict != Some(ResolveType::Rollback))?;
                self.verify_insert(
                    with.as_ref(),
                    tbl_name,
                    columns,
                    body,
                    returning,
                    mode,
                    &scope,
                )
            }
            (Mode::Schema, _) => self.schema(stmt, &scope),
            _ => Err(rejection()),
        }
    }
}

impl Proof<'_> {
    fn scope<'a>(&self, with: Option<&'a With>, parent: &Lexical<'a>) -> DbResult<Lexical<'a>> {
        let mut scope = parent.clone();
        if let Some(with) = with {
            scope
                .ctes
                .extend(with.ctes.iter().map(|entry| &entry.tbl_name));
            for entry in &with.ctes {
                self.select(&entry.select, &scope)?;
            }
        }
        Ok(scope)
    }

    fn select(&self, select: &Select, parent: &Lexical<'_>) -> DbResult<()> {
        let scope = self.scope(select.with.as_ref(), parent)?;
        for part in std::iter::once(&select.body.select)
            .chain(select.body.compounds.iter().map(|part| &part.select))
        {
            match part {
                OneSelect::Select {
                    distinctness,
                    columns,
                    from,
                    where_clause,
                    group_by,
                    window_clause,
                } => {
                    if let Some(distinctness) = distinctness {
                        for expr in distinctness.exprs() {
                            self.expr(expr, &scope)?;
                        }
                    }
                    if let Some(from) = from {
                        self.from(from, &scope)?;
                    }
                    self.results(columns, &scope, true)?;
                    self.optional(where_clause.as_deref(), &scope)?;
                    if let Some(group) = group_by {
                        for expr in &group.exprs {
                            self.expr(expr, &scope)?;
                        }
                        self.optional(group.having.as_deref(), &scope)?;
                    }
                    for definition in window_clause {
                        self.window(&definition.window, &scope)?;
                    }
                }
                OneSelect::Values(rows) => {
                    for value in rows.iter().flatten() {
                        self.expr(value, &scope)?;
                    }
                }
            }
        }
        self.sorted(&select.order_by, &scope)?;
        if let Some(limit) = &select.limit {
            self.expr(&limit.expr, &scope)?;
            self.optional(limit.offset.as_deref(), &scope)?;
        }
        Ok(())
    }

    fn from(&self, from: &FromClause, scope: &Lexical<'_>) -> DbResult<()> {
        self.source(&from.select, scope)?;
        for join in &from.joins {
            self.source(&join.table, scope)?;
            match &join.constraint {
                Some(JoinConstraint::On(expr)) => self.expr(expr, scope)?,
                Some(JoinConstraint::Using(names)) => {
                    for name in names {
                        self.column(name, scope)?;
                    }
                }
                None => {}
            }
        }
        Ok(())
    }

    fn source(&self, source: &SelectTable, scope: &Lexical<'_>) -> DbResult<()> {
        match source {
            SelectTable::Table(name, _, indexed) => {
                let object = self.read_reference(name, scope)?;
                self.index(indexed.as_ref(), object)
            }
            SelectTable::TableCall(name, args, _) => {
                self.table_function(name)?;
                for arg in args {
                    self.expr(arg, scope)?;
                }
                Ok(())
            }
            SelectTable::Select {
                select,
                alias,
                lateral,
            } => {
                require(!lateral)?;
                if alias.as_ref().is_some_and(As::is_explicit) && self.starter_read(select) {
                    Ok(())
                } else {
                    self.select(select, scope)
                }
            }
            SelectTable::Sub(from, _) => self.from(from, scope),
        }
    }

    fn table_function(&self, name: &QualifiedName) -> DbResult<()> {
        require(
            (name.namespace.is_none() || main(name))
                && (eq(&name.name, "json_each") || eq(&name.name, "json_tree")),
        )
    }

    fn index(&self, indexed: Option<&Indexed>, target: Option<&Object>) -> DbResult<()> {
        if let Some(Indexed::IndexedBy(index)) = indexed {
            let index = self.object(index, &[ObjectKind::Index])?;
            require(target.is_some_and(|target| index.of_table == Some(target.n)))?;
        }
        Ok(())
    }

    fn column(&self, name: &Name, scope: &Lexical<'_>) -> DbResult<()> {
        require(
            scope.raw_starter.is_none()
                || !(hidden_column(name.as_str()) || rowid_name(name.as_str())),
        )
    }

    fn results(&self, columns: &[ResultColumn], scope: &Lexical<'_>, star: bool) -> DbResult<()> {
        for column in columns {
            match column {
                ResultColumn::Expr(expr, _) => self.expr(expr, scope)?,
                ResultColumn::Star => require(star)?,
                ResultColumn::TableStar(name) => {
                    require(star && scope.raw_starter.is_none_or(|raw| !eq(name, raw.as_str())))?;
                }
            }
        }
        Ok(())
    }

    fn optional(&self, expr: Option<&Expr>, scope: &Lexical<'_>) -> DbResult<()> {
        if let Some(expr) = expr {
            self.expr(expr, scope)?;
        }
        Ok(())
    }

    fn sorted(&self, columns: &[SortedColumn], scope: &Lexical<'_>) -> DbResult<()> {
        for column in columns {
            self.expr(&column.expr, scope)?;
        }
        Ok(())
    }

    fn window(&self, window: &Window, scope: &Lexical<'_>) -> DbResult<()> {
        for expr in &window.partition_by {
            self.expr(expr, scope)?;
        }
        self.sorted(&window.order_by, scope)?;
        if let Some(frame) = &window.frame_clause {
            for bound in std::iter::once(&frame.start).chain(frame.end.iter()) {
                if let FrameBound::Following(expr) | FrameBound::Preceding(expr) = bound {
                    self.expr(expr, scope)?;
                }
            }
        }
        Ok(())
    }

    fn function(&self, name: &Name, tail: &FunctionTail, scope: &Lexical<'_>) -> DbResult<()> {
        require(pure_function(name.as_str()))?;
        self.optional(tail.filter_clause.as_deref(), scope)?;
        if let Some(Over::Window(window)) = tail.over_clause.as_deref() {
            self.window(window, scope)?;
        }
        Ok(())
    }

    fn expr(&self, expr: &Expr, scope: &Lexical<'_>) -> DbResult<()> {
        match expr {
            Expr::Id(name) | Expr::Name(name) | Expr::Qualified(_, name) => {
                self.column(name, scope)
            }
            Expr::Literal(_) | Expr::Parameter(_) | Expr::Default => Ok(()),
            Expr::Binary(lhs, _, rhs) => {
                self.expr(lhs, scope)?;
                self.expr(rhs, scope)
            }
            Expr::Between {
                lhs, start, end, ..
            } => {
                self.expr(lhs, scope)?;
                self.expr(start, scope)?;
                self.expr(end, scope)
            }
            Expr::Like {
                lhs, rhs, escape, ..
            } => {
                self.expr(lhs, scope)?;
                self.expr(rhs, scope)?;
                self.optional(escape.as_deref(), scope)
            }
            Expr::Cast { expr, .. }
            | Expr::IsNull(expr)
            | Expr::NotNull(expr)
            | Expr::Unary(_, expr)
            | Expr::Collate(expr, _) => self.expr(expr, scope),
            Expr::Case {
                base,
                when_then_pairs,
                else_expr,
            } => {
                self.optional(base.as_deref(), scope)?;
                for (when, then) in when_then_pairs {
                    self.expr(when, scope)?;
                    self.expr(then, scope)?;
                }
                self.optional(else_expr.as_deref(), scope)
            }
            Expr::Exists(select) | Expr::Subquery(select) => self.select(select, scope),
            Expr::InList { lhs, rhs, .. } => {
                self.expr(lhs, scope)?;
                for expr in rhs {
                    self.expr(expr, scope)?;
                }
                Ok(())
            }
            Expr::InSelect { lhs, rhs, .. } => {
                self.expr(lhs, scope)?;
                self.select(rhs, scope)
            }
            Expr::InTable { lhs, rhs, args, .. } => {
                self.expr(lhs, scope)?;
                if args.is_empty() {
                    self.read_reference(rhs, scope).map(drop)
                } else {
                    self.table_function(rhs)?;
                    for arg in args {
                        self.expr(arg, scope)?;
                    }
                    Ok(())
                }
            }
            Expr::FunctionCall {
                name,
                args,
                order_by,
                within_group,
                filter_over,
                ..
            } => {
                self.function(name, filter_over, scope)?;
                for arg in args {
                    self.expr(arg, scope)?;
                }
                self.sorted(order_by, scope)?;
                self.sorted(within_group, scope)
            }
            Expr::FunctionCallStar {
                name, filter_over, ..
            } => self.function(name, filter_over, scope),
            Expr::Parenthesized(items) => {
                for item in items {
                    self.expr(item, scope)?;
                }
                Ok(())
            }
            Expr::Raise(policy, message) => {
                require(scope.trigger && *policy != ResolveType::Rollback)?;
                self.optional(message.as_deref(), scope)
            }
            _ => Err(rejection()),
        }
    }
}

impl Proof<'_> {
    fn writable(
        &self,
        name: &QualifiedName,
        indexed: Option<&Indexed>,
    ) -> DbResult<Option<Starter>> {
        require(main(name))?;
        if let Some(starter) = Starter::from_physical(name.name.as_str()) {
            require(starter.writable() && indexed.is_none())?;
            return Ok(Some(starter));
        }
        let object = self.object(&name.name, &[ObjectKind::Table, ObjectKind::View])?;
        self.index(indexed, Some(object))?;
        Ok(None)
    }

    fn verify_update(&self, update: &Update, parent: &Lexical<'_>) -> DbResult<()> {
        require(update.or_conflict != Some(ResolveType::Rollback))?;
        let starter = self.writable(&update.tbl_name, update.indexed.as_ref())?;
        let mut scope = self.scope(update.with.as_ref(), parent)?;
        if starter.is_some() {
            scope.raw_starter = Some(
                update
                    .tbl_name
                    .alias
                    .as_ref()
                    .unwrap_or(&update.tbl_name.name),
            );
        }
        if let Some(from) = &update.from {
            if let Some(target) = scope.raw_starter {
                require(!exposes_alias(from, target.as_str()))?;
            }
            self.from(from, &scope)?;
        }
        self.sets(&update.sets, &scope, starter)?;
        self.filter(
            &update.tbl_name,
            update.where_clause.as_deref(),
            starter,
            &scope,
        )?;
        self.results(&update.returning, &scope, starter.is_none())
    }

    fn verify_delete(
        &self,
        with: Option<&With>,
        target: &QualifiedName,
        indexed: Option<&Indexed>,
        filter: Option<&Expr>,
        returning: &[ResultColumn],
        parent: &Lexical<'_>,
    ) -> DbResult<()> {
        let starter = self.writable(target, indexed)?;
        let mut scope = self.scope(with, parent)?;
        if starter.is_some() {
            scope.raw_starter = Some(target.alias.as_ref().unwrap_or(&target.name));
        }
        self.filter(target, filter, starter, &scope)?;
        self.results(returning, &scope, starter.is_none())
    }

    fn filter(
        &self,
        name: &QualifiedName,
        filter: Option<&Expr>,
        starter: Option<Starter>,
        scope: &Lexical<'_>,
    ) -> DbResult<()> {
        if starter.is_none() {
            return self.optional(filter, scope);
        }
        let alias = name.alias.as_ref().unwrap_or(&name.name);
        self.optional(self.guarded_tail(alias, filter)?, scope)
    }

    fn guarded_tail<'a>(
        &self,
        target: &Name,
        filter: Option<&'a Expr>,
    ) -> DbResult<Option<&'a Expr>> {
        let Some(filter) = filter else {
            return Err(rejection());
        };
        let (guard, predicate) = match filter {
            Expr::Binary(guard, Operator::And, predicate) => {
                let Expr::Parenthesized(items) = predicate.as_ref() else {
                    return Err(rejection());
                };
                let [predicate] = items.as_slice() else {
                    return Err(rejection());
                };
                (guard.as_ref(), Some(predicate.as_ref()))
            }
            guard => (guard, None),
        };
        require(matches!(guard, Expr::Binary(left, Operator::Equals, right)
            if matches!(left.as_ref(), Expr::Qualified(table, column)
                if eq(table, target.as_str()) && eq(column, "thread_id"))
                && self.tenant(right)))?;
        Ok(predicate)
    }

    fn sets(&self, sets: &[Set], scope: &Lexical<'_>, starter: Option<Starter>) -> DbResult<()> {
        for set in sets {
            require(!set.col_names.is_empty())?;
            if let Some(starter) = starter {
                require(
                    set.col_names
                        .iter()
                        .all(|name| starter.columns().iter().any(|c| eq(name, c))),
                )?;
            }
            self.expr(&set.expr, scope)?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn verify_insert(
        &self,
        with: Option<&With>,
        target: &QualifiedName,
        columns: &[Name],
        body: &InsertBody,
        returning: &[ResultColumn],
        mode: Mode,
        parent: &Lexical<'_>,
    ) -> DbResult<()> {
        let starter = self.writable(target, None)?;
        let source_slots = match mode {
            Mode::GeneratedInsert { source_slots } => Some(source_slots),
            _ => None,
        };
        require(starter.is_some() == source_slots.is_some())?;
        let mut scope = self.scope(with, parent)?;
        if let (Some(starter), Some(source_slots)) = (starter, source_slots) {
            scope.raw_starter = Some(target.alias.as_ref().unwrap_or(&target.name));
            let [owner, key, rest @ ..] = columns else {
                return Err(rejection());
            };
            require(eq(owner, "thread_id") && eq(key, "id"))?;
            let mut seen = Vec::<&Name>::new();
            for name in rest {
                require(
                    !eq(name, "id")
                        && starter.columns().iter().any(|c| eq(name, c))
                        && !seen.iter().any(|other| eq(name, other.as_str())),
                )?;
                seen.push(name);
            }
            let InsertBody::Select(select, upsert) = body else {
                return Err(rejection());
            };
            require(
                select.with.is_none()
                    && select.body.compounds.is_empty()
                    && select.order_by.is_empty()
                    && select.limit.is_none(),
            )?;
            let OneSelect::Values(rows) = &select.body.select else {
                return Err(rejection());
            };
            let [values] = rows.as_slice() else {
                return Err(rejection());
            };
            require(values.len() == columns.len() && self.tenant(&values[0]))?;
            for (i, value) in values.iter().skip(1).enumerate() {
                require(matches!(value.as_ref(), Expr::Parameter(parameter)
                    if parameter.index.get() as usize == source_slots + i + 1))?;
            }
            self.upsert(upsert.as_deref(), &scope, Some(starter))?;
            self.results(returning, &scope, false)
        } else {
            if let InsertBody::Select(select, upsert) = body {
                self.select(select, &scope)?;
                self.upsert(upsert.as_deref(), &scope, None)?;
            }
            self.results(returning, &scope, true)
        }
    }

    fn upsert(
        &self,
        mut upsert: Option<&Upsert>,
        scope: &Lexical<'_>,
        starter: Option<Starter>,
    ) -> DbResult<()> {
        while let Some(clause) = upsert {
            if let Some(index) = &clause.index {
                if starter.is_some() {
                    let [tenant, key] = index.targets.as_slice() else {
                        return Err(rejection());
                    };
                    require(
                        bare(&tenant.expr, "thread_id") && {
                            let key = match key.expr.as_ref() {
                                Expr::Collate(inner, _) => inner.as_ref(),
                                key => key,
                            };
                            bare(key, "id")
                        },
                    )?;
                } else {
                    self.sorted(&index.targets, scope)?;
                }
                self.optional(index.where_clause.as_deref(), scope)?;
            }
            if let UpsertDo::Set { sets, where_clause } = &clause.do_clause {
                self.sets(sets, scope, starter)?;
                self.optional(where_clause.as_deref(), scope)?;
            }
            upsert = clause.next.as_deref();
        }
        Ok(())
    }
}

impl Proof<'_> {
    fn schema(&self, stmt: &Stmt, scope: &Lexical<'_>) -> DbResult<()> {
        match stmt {
            Stmt::CreateTable {
                temporary,
                tbl_name,
                body,
                ..
            } => {
                require(!temporary)?;
                self.schema_target(tbl_name, ObjectKind::Table)?;
                match body {
                    CreateTableBody::AsSelect(select) => self.select(select, scope),
                    CreateTableBody::ColumnsAndConstraints {
                        columns,
                        constraints,
                        options,
                    } => {
                        require(!options.contains_without_rowid())?;
                        for column in columns {
                            self.definition(column, scope)?;
                        }
                        for constraint in constraints {
                            self.table_constraint(&constraint.constraint, scope)?;
                        }
                        Ok(())
                    }
                }
            }
            Stmt::CreateView {
                temporary,
                view_name,
                select,
                ..
            } => {
                require(!temporary)?;
                self.schema_target(view_name, ObjectKind::View)?;
                self.select(select, scope)
            }
            Stmt::CreateIndex {
                idx_name,
                tbl_name,
                using,
                columns,
                with_clause,
                where_clause,
                ..
            } => {
                require(using.is_none() && with_clause.is_empty())?;
                let index = self.schema_target(idx_name, ObjectKind::Index)?;
                let table = self.object(tbl_name, &[ObjectKind::Table])?;
                require(index.of_table == Some(table.n))?;
                self.sorted(columns, scope)?;
                self.optional(where_clause.as_deref(), scope)
            }
            Stmt::CreateTrigger {
                temporary,
                trigger_name,
                tbl_name,
                when_clause,
                commands,
                ..
            } => {
                require(
                    !temporary
                        && tbl_name.alias.is_none()
                        && (tbl_name.namespace.is_none() || main(tbl_name)),
                )?;
                let trigger = self.schema_target(trigger_name, ObjectKind::Trigger)?;
                let target = self.object(&tbl_name.name, &[ObjectKind::Table, ObjectKind::View])?;
                require(trigger.of_table == Some(target.n))?;
                let scope = Lexical {
                    trigger: true,
                    ..scope.clone()
                };
                self.optional(when_clause.as_deref(), &scope)?;
                for command in commands {
                    self.trigger_cmd(command, &scope)?;
                }
                Ok(())
            }
            Stmt::AlterTable(AlterTable { name, body }) => {
                self.schema_target(name, ObjectKind::Table)?;
                match body {
                    AlterTableBody::AddColumn(column) => self.definition(column, scope),
                    AlterTableBody::RenameColumn { .. } | AlterTableBody::DropColumn(_) => Ok(()),
                    _ => Err(rejection()),
                }
            }
            Stmt::DropTable { tbl_name, .. } => {
                self.schema_target(tbl_name, ObjectKind::Table).map(drop)
            }
            Stmt::DropIndex { idx_name, .. } => {
                self.schema_target(idx_name, ObjectKind::Index).map(drop)
            }
            Stmt::DropTrigger { trigger_name, .. } => self
                .schema_target(trigger_name, ObjectKind::Trigger)
                .map(drop),
            Stmt::DropView { view_name, .. } => {
                self.schema_target(view_name, ObjectKind::View).map(drop)
            }
            _ => Err(rejection()),
        }
    }

    fn schema_target(&self, target: &QualifiedName, kind: ObjectKind) -> DbResult<&Object> {
        require(main(target) && target.alias.is_none())?;
        self.object(&target.name, &[kind])
    }

    fn definition(&self, column: &ColumnDefinition, scope: &Lexical<'_>) -> DbResult<()> {
        for constraint in &column.constraints {
            match &constraint.constraint {
                ColumnConstraint::Check { expr, .. }
                | ColumnConstraint::Default(expr)
                | ColumnConstraint::Generated { expr, .. } => self.expr(expr, scope)?,
                ColumnConstraint::ForeignKey { clause, .. } => {
                    self.object(&clause.tbl_name, &[ObjectKind::Table])?;
                }
                ColumnConstraint::PrimaryKey {
                    conflict_clause, ..
                }
                | ColumnConstraint::NotNull {
                    conflict_clause, ..
                }
                | ColumnConstraint::Unique(conflict_clause) => {
                    require(*conflict_clause != Some(ResolveType::Rollback))?;
                }
                ColumnConstraint::Collate { .. } => {}
                ColumnConstraint::Identity(_) => return Err(rejection()),
            }
        }
        Ok(())
    }

    fn table_constraint(&self, constraint: &TableConstraint, scope: &Lexical<'_>) -> DbResult<()> {
        match constraint {
            TableConstraint::Check { expr, .. } => self.expr(expr, scope),
            TableConstraint::ForeignKey { clause, .. } => self
                .object(&clause.tbl_name, &[ObjectKind::Table])
                .map(drop),
            TableConstraint::PrimaryKey {
                columns,
                conflict_clause,
                ..
            }
            | TableConstraint::Unique {
                columns,
                conflict_clause,
            } => {
                require(*conflict_clause != Some(ResolveType::Rollback))?;
                self.sorted(columns, scope)
            }
        }
    }

    fn trigger_target(&self, name: &Name) -> DbResult<Option<Starter>> {
        if let Some(starter) = Starter::from_physical(name.as_str()) {
            require(starter.writable())?;
            return Ok(Some(starter));
        }
        self.object(name, &[ObjectKind::Table, ObjectKind::View])?;
        Ok(None)
    }

    fn trigger_cmd(&self, command: &TriggerCmd, scope: &Lexical<'_>) -> DbResult<()> {
        match command {
            TriggerCmd::Update {
                or_conflict,
                tbl_name,
                sets,
                from,
                where_clause,
            } => {
                require(*or_conflict != Some(ResolveType::Rollback))?;
                let starter = self.trigger_target(tbl_name)?;
                let mut scope = scope.clone();
                if starter.is_some() {
                    scope.raw_starter = Some(tbl_name);
                }
                self.sets(sets, &scope, starter)?;
                if let Some(from) = from {
                    require(starter.is_none() || !exposes_alias(from, tbl_name.as_str()))?;
                    self.from(from, &scope)?;
                }
                let predicate = if starter.is_some() {
                    self.guarded_tail(tbl_name, where_clause.as_deref())?
                } else {
                    where_clause.as_deref()
                };
                self.optional(predicate, &scope)
            }
            TriggerCmd::Delete {
                tbl_name,
                where_clause,
            } => {
                let mut scope = scope.clone();
                let predicate = if self.trigger_target(tbl_name)?.is_some() {
                    scope.raw_starter = Some(tbl_name);
                    self.guarded_tail(tbl_name, where_clause.as_deref())?
                } else {
                    where_clause.as_deref()
                };
                self.optional(predicate, &scope)
            }
            TriggerCmd::Insert {
                or_conflict,
                tbl_name,
                select,
                upsert,
                returning,
                ..
            } => {
                require(*or_conflict != Some(ResolveType::Rollback) && returning.is_empty())?;
                self.object(tbl_name, &[ObjectKind::Table, ObjectKind::View])?;
                self.select(select, scope)?;
                self.upsert(upsert.as_deref(), scope, None)
            }
            TriggerCmd::Select(select) => self.select(select, scope),
        }
    }
}

pub(super) fn starter_projection(select: &Select, tenant: &str) -> Option<Starter> {
    if !(Proof {
        tenant,
        objects: &[],
    })
    .starter_read(select)
    {
        return None;
    }
    let OneSelect::Select {
        from: Some(from), ..
    } = &select.body.select
    else {
        return None;
    };
    let SelectTable::Table(table, _, _) = from.select.as_ref() else {
        return None;
    };
    Starter::from_physical(table.name.as_str())
}

pub(super) fn starter_trigger_filter(
    tenant: &str,
    target: &Name,
    filter: Option<&Expr>,
) -> DbResult<Option<Box<Expr>>> {
    Proof {
        tenant,
        objects: &[],
    }
    .guarded_tail(target, filter)
    .map(|tail| tail.map(|expr| Box::new(expr.clone())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refuses_unscoped_printed_reads_and_writes_without_running_them() {
        let objects = [
            Object {
                n: 1,
                name: "notes".into(),
                kind: ObjectKind::Table,
                of_table: None,
            },
            Object {
                n: 2,
                name: "capture".into(),
                kind: ObjectKind::Trigger,
                of_table: Some(1),
            },
        ];
        let projection = "SELECT id,ts,kind,note,refs,resolution,resolved_at
                           FROM main.thread_journal WHERE thread_id='owner'";
        assert!(verify(
            &format!("SELECT * FROM ({projection}) AS journal JOIN main.thread_obj_1 AS notes"),
            Mode::Read,
            "owner",
            &objects,
        )
        .is_ok());
        for sql in [
            format!("SELECT * FROM ({projection}) AS journal; SELECT 1"),
            format!("SELECT * FROM ({projection}) AS journal, main.unowned_fixture"),
            format!(
                "SELECT * FROM ({}) AS journal",
                projection.replace("'owner'", "'other'")
            ),
            format!(
                "SELECT * FROM ({}) AS journal",
                projection.replace("SELECT id,", "SELECT thread_id,id,")
            ),
            format!("SELECT * FROM ({projection} OR 1) AS journal"),
            "WITH local AS (SELECT * FROM main.thread_journal) SELECT 1 FROM local".into(),
            "SELECT (SELECT 1 FROM main.thread_obj_2) FROM main.thread_obj_1".into(),
        ] {
            assert!(
                verify(&sql, Mode::Read, "owner", &objects).is_err(),
                "{sql}"
            );
        }
        let guarded = "UPDATE main.thread_journal AS journal SET note='x'
                       WHERE journal.thread_id='owner' AND (id=1) RETURNING id";
        assert!(verify(guarded, Mode::Write, "owner", &objects).is_ok());
        for sql in [
            guarded.replace(" AND (id=1)", " OR (id=1)"),
            guarded.replace("AND (id=1)", "AND id=1"),
            guarded.replace("SET note='x'", "SET thread_id='other'"),
            guarded.replace("RETURNING id", "RETURNING *"),
            guarded.replace("RETURNING id", "RETURNING rowid"),
            guarded.replace("RETURNING id", "RETURNING text_written_at"),
            guarded.replace("(id=1)", "(journal.text_written_at IS NULL)"),
            guarded.replace(
                "RETURNING id",
                "RETURNING (SELECT id FROM main.thread_journal)",
            ),
        ] {
            assert!(
                verify(&sql, Mode::Write, "owner", &objects).is_err(),
                "{sql}"
            );
        }
        assert!(verify(guarded, Mode::Read, "owner", &objects).is_err());

        let trigger = "CREATE TRIGGER main.thread_obj_2 AFTER UPDATE ON thread_obj_1 BEGIN
                           DELETE FROM thread_journal
                           WHERE thread_journal.thread_id='owner' AND (id=NEW.id);
                       END";
        assert!(verify(trigger, Mode::Schema, "owner", &objects).is_ok());
        for sql in [
            trigger.replace("thread_journal.thread_id='owner' AND", ""),
            trigger.replace("'owner'", "'another'"),
            trigger.replace("ON thread_obj_1", "ON unrelated_fixture"),
        ] {
            assert!(
                verify(&sql, Mode::Schema, "owner", &objects).is_err(),
                "{sql}"
            );
        }
    }
}
