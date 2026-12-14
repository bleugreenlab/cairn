use cairn_db::storage::{DbError, DbResult};
use turso_ast::{
    As, Expr, FromClause, FunctionTail, JoinConstraint, Name, OneSelect, Over, QualifiedName,
    ResultColumn, Select, SelectTable, SortedColumn, Window, With,
};

use super::{pure_function, Object, ObjectKind, Starter};

pub(super) mod ddl;

#[derive(Clone, Default)]
struct Scope {
    ctes: Vec<String>,
    frames: Vec<Vec<Relation>>,
}

#[derive(Clone)]
struct Relation {
    alias: Name,
    rendered: Option<Name>,
    main_relation: bool,
    starter: Option<Starter>,
    raw: bool,
}

impl Scope {
    fn enter(&self, relations: Vec<Relation>) -> Self {
        let mut scope = self.clone();
        scope.frames.push(relations);
        scope
    }

    fn shadows(&self, table: &QualifiedName) -> bool {
        table.namespace.is_none()
            && self
                .ctes
                .iter()
                .any(|name| name.eq_ignore_ascii_case(table.name.as_str()))
    }
}

pub(super) struct Resolver<'a> {
    pub(super) tenant: &'a str,
    pub(super) objects: &'a [Object],
    pub(super) catalog: Option<&'a CatalogSources>,
    pub(super) missing_catalog: Option<&'a std::cell::Cell<Option<CatalogKind>>>,
    pub(super) reverse: bool,
    pub(super) persistent: bool,
}

#[derive(Clone, Copy)]
pub(super) enum CatalogKind {
    Schema,
    Sequence,
}

#[derive(Default)]
pub(super) struct CatalogSources {
    pub(super) schema: Option<Select>,
    pub(super) sequence: Option<Select>,
}

fn refuse(message: impl Into<String>) -> DbError {
    DbError::internal(message)
}

fn check_schema(name: &QualifiedName) -> DbResult<()> {
    if let Some(schema) = &name.namespace {
        if !schema.as_str().eq_ignore_ascii_case("main") {
            return Err(refuse(format!("no such database: {}", schema.as_str())));
        }
    }
    Ok(())
}

fn quoted(name: &str) -> Name {
    Name::from_string(super::sql_identifier(name))
}

fn missing(table: &str) -> DbError {
    refuse(format!("no such table: {table}"))
}

impl Resolver<'_> {
    pub(super) fn read(&self, select: &mut Select) -> DbResult<()> {
        self.select(select, &Scope::default())
    }

    fn with(&self, with: &mut Option<With>, enclosing: &Scope) -> DbResult<Scope> {
        let mut scope = enclosing.clone();
        if let Some(with) = with {
            // SQLite resolves forward as well as recursive WITH references.
            // A schema-qualified reference is still a real relation.
            scope
                .ctes
                .extend(with.ctes.iter().map(|cte| cte.tbl_name.as_str().to_owned()));
            for cte in &mut with.ctes {
                self.select(&mut cte.select, &scope)?;
            }
        }
        Ok(scope)
    }

    fn select(&self, select: &mut Select, enclosing: &Scope) -> DbResult<()> {
        let scope = self.with(&mut select.with, enclosing)?;
        let order_scope = match &select.body.select {
            OneSelect::Select {
                from: Some(from), ..
            } => scope.enter(relations(from, &scope)),
            _ => scope.clone(),
        };
        self.one_select(&mut select.body.select, &scope)?;
        for compound in &mut select.body.compounds {
            self.one_select(&mut compound.select, &scope)?;
        }
        self.sorted(&mut select.order_by, &order_scope)?;
        if let Some(limit) = &mut select.limit {
            self.expr(&mut limit.expr, &scope)?;
            self.optional(&mut limit.offset, &scope)?;
        }
        Ok(())
    }

    fn one_select(&self, select: &mut OneSelect, scope: &Scope) -> DbResult<()> {
        match select {
            OneSelect::Select {
                distinctness,
                columns,
                from,
                where_clause,
                group_by,
                window_clause,
            } => {
                let local = scope.enter(
                    from.as_ref()
                        .map_or_else(Vec::new, |from| relations(from, scope)),
                );
                let scope = &local;
                if let Some(distinctness) = distinctness {
                    for item in distinctness.exprs_mut() {
                        self.expr(item, scope)?;
                    }
                }
                if let Some(from) = from {
                    self.resolve_from(from, scope)?;
                }
                self.result_columns(columns, scope)?;
                self.optional(where_clause, scope)?;
                if let Some(group) = group_by {
                    for item in &mut group.exprs {
                        self.expr(item, scope)?;
                    }
                    self.optional(&mut group.having, scope)?;
                }
                for definition in window_clause {
                    self.window(&mut definition.window, scope)?;
                }
            }
            OneSelect::Values(rows) => {
                for item in rows.iter_mut().flatten() {
                    self.expr(item, scope)?;
                }
            }
        }
        Ok(())
    }

    fn resolve_from(&self, from: &mut FromClause, scope: &Scope) -> DbResult<()> {
        self.relation(&mut from.select, scope)?;
        for join in &mut from.joins {
            self.relation(&mut join.table, scope)?;
            if let Some(JoinConstraint::On(expr)) = &mut join.constraint {
                self.expr(expr, scope)?;
            }
        }
        Ok(())
    }

    fn relation(&self, from: &mut SelectTable, scope: &Scope) -> DbResult<()> {
        if self.reverse {
            return self.logical_relation(from, scope);
        }
        match from {
            SelectTable::Table(table, alias, indexed) => {
                check_schema(table)?;
                if scope.shadows(table) {
                    return Ok(());
                }
                let logical = table.name.as_str();
                let kind = match logical.to_ascii_lowercase().as_str() {
                    "sqlite_schema" | "sqlite_master" => Some(CatalogKind::Schema),
                    "sqlite_sequence" => Some(CatalogKind::Sequence),
                    _ => None,
                };
                if let Some(kind) = kind {
                    if indexed.is_some() {
                        return Err(refuse("INDEXED BY cannot target the thread catalog"));
                    }
                    let select = self.catalog.and_then(|sources| match kind {
                        CatalogKind::Schema => sources.schema.as_ref(),
                        CatalogKind::Sequence => sources.sequence.as_ref(),
                    });
                    let Some(select) = select.cloned() else {
                        if let Some(missing) = self.missing_catalog {
                            missing.set(Some(kind));
                        }
                        return Err(missing(logical));
                    };
                    let alias = alias.clone().or_else(|| Some(As::As(table.name.clone())));
                    *from = SelectTable::Select {
                        select,
                        alias,
                        lateral: false,
                    };
                    return Ok(());
                }
                if let Some(starter) = Starter::from_logical(logical) {
                    if indexed.is_some() {
                        return Err(refuse("INDEXED BY cannot target a starter projection"));
                    }
                    let alias = alias.clone().or_else(|| Some(As::As(table.name.clone())));
                    *from = SelectTable::Select {
                        select: self.starter_projection(starter)?,
                        alias,
                        lateral: false,
                    };
                    return Ok(());
                }
                let object = self
                    .objects
                    .iter()
                    .find(|object| {
                        matches!(object.kind, ObjectKind::Table | ObjectKind::View)
                            && object.name.eq_ignore_ascii_case(logical)
                    })
                    .ok_or_else(|| missing(logical))?;
                if let Some(turso_ast::Indexed::IndexedBy(name)) = indexed {
                    let index = self
                        .objects
                        .iter()
                        .find(|index| {
                            index.kind == ObjectKind::Index
                                && index.of_table == Some(object.n)
                                && index.name.eq_ignore_ascii_case(name.as_str())
                        })
                        .ok_or_else(|| refuse(format!("no such index: {}", name.as_str())))?;
                    *name = quoted(&index.physical_name());
                }
                if alias.is_none() {
                    *alias = Some(As::As(table.name.clone()));
                }
                table.name = quoted(&object.physical_name());
                table.namespace = Some(Name::exact("main".into()));
            }
            SelectTable::TableCall(table, args, _) => {
                check_schema(table)?;
                self.table_function(table.name.as_str())?;
                for arg in args {
                    self.expr(arg, scope)?;
                }
            }
            SelectTable::Select {
                select, lateral, ..
            } => {
                if *lateral {
                    return Err(refuse("unsupported lateral subquery"));
                }
                self.select(select, scope)?;
            }
            SelectTable::Sub(from, _) => self.resolve_from(from, scope)?,
        }
        Ok(())
    }

    fn starter_projection(&self, starter: Starter) -> DbResult<Select> {
        let sql = format!(
            "SELECT {} FROM main.{} WHERE thread_id = {}",
            starter.columns().join(", "),
            starter.physical(),
            super::sql_text(self.tenant),
        );
        let mut parser = turso_parser::parser::Parser::new(sql.as_bytes());
        match parser
            .next_cmd()
            .map_err(|error| refuse(error.to_string()))?
        {
            Some(turso_ast::Cmd::Stmt(turso_ast::Stmt::Select(select))) => Ok(select),
            _ => Err(refuse("could not build the thread starter projection")),
        }
    }

    fn table_function(&self, name: &str) -> DbResult<()> {
        if ["json_each", "json_tree"]
            .iter()
            .any(|allowed| name.eq_ignore_ascii_case(allowed))
        {
            Ok(())
        } else {
            Err(refuse(format!("no such table: {name}")))
        }
    }
}

impl Resolver<'_> {
    fn result_columns(&self, columns: &mut [ResultColumn], scope: &Scope) -> DbResult<()> {
        for column in columns {
            if let ResultColumn::Expr(expr, alias) = column {
                if let Some(As::ImplicitColumnName(label)) = alias {
                    let original = expr.clone();
                    self.expr(expr, scope)?;
                    let simple = matches!(
                        original.as_ref(),
                        Expr::Id(_)
                            | Expr::Name(_)
                            | Expr::Qualified(_, _)
                            | Expr::DoublyQualified(_, _, _)
                    );
                    if !simple && (self.persistent || *expr != original) {
                        // The engine can reformat stored definitions, even
                        // when the resolver has not changed the expression.
                        *alias = Some(As::As(quoted(label.as_str())));
                    } else if *expr != original {
                        // Simple references get their names from the resolved column.
                        *alias = Some(As::ImplicitColumnName(Name::exact(expr.to_string())));
                    }
                } else {
                    self.expr(expr, scope)?;
                }
            }
        }
        Ok(())
    }

    fn sorted(&self, columns: &mut [SortedColumn], scope: &Scope) -> DbResult<()> {
        for column in columns {
            self.expr(&mut column.expr, scope)?;
        }
        Ok(())
    }

    fn optional(&self, expr: &mut Option<Box<Expr>>, scope: &Scope) -> DbResult<()> {
        if let Some(expr) = expr {
            self.expr(expr, scope)?;
        }
        Ok(())
    }

    fn window(&self, window: &mut Window, scope: &Scope) -> DbResult<()> {
        for item in &mut window.partition_by {
            self.expr(item, scope)?;
        }
        self.sorted(&mut window.order_by, scope)?;
        if let Some(frame) = &mut window.frame_clause {
            for bound in std::iter::once(&mut frame.start).chain(frame.end.iter_mut()) {
                match bound {
                    turso_ast::FrameBound::Preceding(expr)
                    | turso_ast::FrameBound::Following(expr) => self.expr(expr, scope)?,
                    turso_ast::FrameBound::CurrentRow
                    | turso_ast::FrameBound::UnboundedFollowing
                    | turso_ast::FrameBound::UnboundedPreceding => {}
                }
            }
        }
        Ok(())
    }

    fn function(&self, name: &Name, tail: &mut FunctionTail, scope: &Scope) -> DbResult<()> {
        if !pure_function(name.as_str()) {
            return Err(refuse(format!("no such function: {}", name.as_str())));
        }
        self.optional(&mut tail.filter_clause, scope)?;
        if let Some(Over::Window(window)) = tail.over_clause.as_deref_mut() {
            self.window(window, scope)?;
        }
        Ok(())
    }

    fn expr(&self, expr: &mut Expr, scope: &Scope) -> DbResult<()> {
        match expr {
            Expr::Between {
                lhs, start, end, ..
            } => {
                self.expr(lhs, scope)?;
                self.expr(start, scope)?;
                self.expr(end, scope)?;
            }
            Expr::Binary(lhs, _, rhs) => {
                self.expr(lhs, scope)?;
                self.expr(rhs, scope)?;
            }
            Expr::Case {
                base,
                when_then_pairs,
                else_expr,
            } => {
                self.optional(base, scope)?;
                for (when, then) in when_then_pairs {
                    self.expr(when, scope)?;
                    self.expr(then, scope)?;
                }
                self.optional(else_expr, scope)?;
            }
            Expr::Cast { expr, .. }
            | Expr::Collate(expr, _)
            | Expr::IsNull(expr)
            | Expr::NotNull(expr)
            | Expr::Unary(_, expr) => self.expr(expr, scope)?,
            Expr::DoublyQualified(schema, table, column) => {
                if self.reverse {
                    return Err(refuse("the registered thread schema cannot be rendered"));
                }
                if !schema.as_str().eq_ignore_ascii_case("main") {
                    return Err(refuse(format!("no such database: {}", schema.as_str())));
                }
                let relation = scope
                    .frames
                    .iter()
                    .rev()
                    .flatten()
                    .find(|r| r.alias.as_str().eq_ignore_ascii_case(table.as_str()))
                    .filter(|r| r.main_relation)
                    .ok_or_else(|| {
                        refuse(format!(
                            "no such column: main.{}.{}",
                            table.as_str(),
                            column.as_str()
                        ))
                    })?;
                relation_column(column, relation)?;
                *expr = Expr::Qualified(relation.alias.clone(), column.clone());
            }
            Expr::Exists(select) | Expr::Subquery(select) => self.select(select, scope)?,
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
                self.sorted(within_group, scope)?;
            }
            Expr::FunctionCallStar {
                name, filter_over, ..
            } => {
                self.function(name, filter_over, scope)?;
            }
            Expr::InList { lhs, rhs, .. } => {
                self.expr(lhs, scope)?;
                for item in rhs {
                    self.expr(item, scope)?;
                }
            }
            Expr::InSelect { lhs, rhs, .. } => {
                self.expr(lhs, scope)?;
                self.select(rhs, scope)?;
            }
            Expr::InTable {
                lhs,
                rhs,
                args,
                not,
            } => {
                self.expr(lhs, scope)?;
                check_schema(rhs)?;
                if self.reverse && args.is_empty() && !scope.shadows(rhs) {
                    self.logical_name(&mut rhs.name)?;
                } else if !args.is_empty() {
                    self.table_function(rhs.name.as_str())?;
                    for arg in args {
                        self.expr(arg, scope)?;
                    }
                } else if !scope.shadows(rhs) {
                    let mut relation = SelectTable::Table(*rhs.clone(), None, None);
                    self.relation(&mut relation, scope)?;
                    *expr = Expr::InSelect {
                        lhs: lhs.clone(),
                        not: *not,
                        rhs: Box::new(Select {
                            with: None,
                            order_by: Vec::new(),
                            limit: None,
                            body: turso_ast::SelectBody {
                                compounds: Vec::new(),
                                select: OneSelect::Select {
                                    distinctness: None,
                                    columns: vec![ResultColumn::Star],
                                    from: Some(FromClause {
                                        select: Box::new(relation),
                                        joins: Vec::new(),
                                    }),
                                    where_clause: None,
                                    group_by: None,
                                    window_clause: Vec::new(),
                                },
                            },
                        }),
                    };
                }
            }
            Expr::Like {
                lhs, rhs, escape, ..
            } => {
                self.expr(lhs, scope)?;
                self.expr(rhs, scope)?;
                self.optional(escape, scope)?;
            }
            Expr::Parenthesized(items) => {
                for item in items {
                    self.expr(item, scope)?;
                }
            }
            Expr::Raise(_, message) => self.optional(message, scope)?,
            Expr::Parameter(parameter) if !self.reverse => {
                parameter.kind = turso_ast::ParameterKind::Numbered;
            }
            Expr::Parameter(_) => {}
            Expr::Id(name) | Expr::Name(name) => {
                if self.reverse {
                    return Ok(());
                }
                let frame = scope.frames.iter().rev().find(|frame| !frame.is_empty());
                if let Some([relation]) = frame.map(Vec::as_slice) {
                    relation_column(name, relation)?;
                } else if super::rowid_name(name.as_str())
                    && frame.is_some_and(|frame| frame.iter().any(|r| r.starter.is_some()))
                {
                    return Err(refuse(format!("ambiguous column name: {}", name.as_str())));
                }
            }
            Expr::Qualified(table, name) => {
                if let Some(relation) = scope
                    .frames
                    .iter()
                    .rev()
                    .flatten()
                    .find(|r| r.alias.as_str().eq_ignore_ascii_case(table.as_str()))
                {
                    if !self.reverse {
                        relation_column(name, relation)?;
                    }
                    if let Some(rendered) = &relation.rendered {
                        *table = rendered.clone();
                    }
                }
            }
            Expr::Literal(_) | Expr::Default => {}
            _ => return Err(refuse("unsupported expression in thread SQL")),
        }
        Ok(())
    }
}

impl Resolver<'_> {
    /// Returns true for a starter INSERT, whose source is resolved here but
    /// whose target and conflict action are rewritten by the insert expander.
    pub(super) fn write(&self, stmt: &mut turso_ast::Stmt) -> DbResult<bool> {
        use turso_ast::{InsertBody, Stmt};

        let enclosing = Scope::default();
        match stmt {
            Stmt::Select(select) => self.read(select)?,
            Stmt::Insert {
                with,
                or_conflict,
                tbl_name,
                columns,
                body,
                returning,
                overriding_system_value,
            } => {
                self.conflict(*or_conflict)?;
                if *overriding_system_value {
                    return Err(refuse("unsupported INSERT override"));
                }
                let scope = self.with(with, &enclosing)?;
                let target = tbl_name.clone();
                let starter = self.write_relation(tbl_name, None, true)?;
                let target_scope = scope.enter(vec![target_relation(&target, starter)]);
                if let InsertBody::Select(select, upsert) = body {
                    self.select(select, &scope)?;
                    self.upsert(upsert.as_deref_mut(), &target_scope, starter)?;
                }
                if let Some(starter) = starter {
                    for column in columns {
                        self.starter_column(starter, column)?;
                    }
                }
                self.returning(returning, &target_scope, starter)?;
                return Ok(starter.is_some());
            }
            Stmt::Update(update) => {
                self.conflict(update.or_conflict)?;
                let scope = self.with(&mut update.with, &enclosing)?;
                let target = update.tbl_name.clone();
                let starter =
                    self.write_relation(&mut update.tbl_name, update.indexed.as_mut(), false)?;
                let mut local = vec![target_relation(&target, starter)];
                if let Some(from) = &update.from {
                    local.extend(relations(from, &scope));
                }
                let scope = scope.enter(local);
                if let Some(from) = &mut update.from {
                    self.resolve_from(from, &scope)?;
                }
                self.assignments(&mut update.sets, &scope, starter)?;
                self.optional(&mut update.where_clause, &scope)?;
                self.returning(&mut update.returning, &scope, starter)?;
                if starter.is_some() {
                    self.guard(&update.tbl_name, &mut update.where_clause);
                }
            }
            Stmt::Delete {
                with,
                tbl_name,
                indexed,
                where_clause,
                returning,
                truncate,
            } => {
                if *truncate {
                    return Err(refuse("unsupported TRUNCATE"));
                }
                let scope = self.with(with, &enclosing)?;
                let target = tbl_name.clone();
                let starter = self.write_relation(tbl_name, indexed.as_mut(), false)?;
                let scope = scope.enter(vec![target_relation(&target, starter)]);
                self.optional(where_clause, &scope)?;
                self.returning(returning, &scope, starter)?;
                if starter.is_some() {
                    self.guard(tbl_name, where_clause);
                }
            }
            _ => return Err(refuse("unsupported thread SQL write")),
        }
        Ok(false)
    }

    fn write_relation(
        &self,
        name: &mut QualifiedName,
        indexed: Option<&mut turso_ast::Indexed>,
        expand_insert: bool,
    ) -> DbResult<Option<Starter>> {
        check_schema(name)?;
        let logical = name.name.as_str();
        if let Some(starter) = Starter::from_logical(logical) {
            if !starter.writable() {
                return Err(refuse("the thread grant ledger is read-only"));
            }
            if indexed.is_some() {
                return Err(refuse("INDEXED BY cannot target a starter record"));
            }
            if !expand_insert {
                if name.alias.is_none() {
                    name.alias = Some(name.name.clone());
                }
                name.namespace = Some(Name::exact("main".into()));
                name.name = quoted(starter.physical());
            }
            return Ok(Some(starter));
        }

        let object = self
            .objects
            .iter()
            .find(|object| {
                matches!(object.kind, ObjectKind::Table | ObjectKind::View)
                    && object.name.eq_ignore_ascii_case(logical)
            })
            .ok_or_else(|| missing(logical))?;
        if let Some(turso_ast::Indexed::IndexedBy(name)) = indexed {
            let index = self
                .objects
                .iter()
                .find(|index| {
                    index.kind == ObjectKind::Index
                        && index.of_table == Some(object.n)
                        && index.name.eq_ignore_ascii_case(name.as_str())
                })
                .ok_or_else(|| refuse(format!("no such index: {}", name.as_str())))?;
            *name = quoted(&index.physical_name());
        }
        if name.alias.is_none() {
            name.alias = Some(name.name.clone());
        }
        name.namespace = Some(Name::exact("main".into()));
        name.name = quoted(&object.physical_name());
        Ok(None)
    }

    fn conflict(&self, policy: Option<turso_ast::ResolveType>) -> DbResult<()> {
        if policy == Some(turso_ast::ResolveType::Rollback) {
            return Err(refuse(
                "ROLLBACK cannot control the enclosing thread transaction",
            ));
        }
        Ok(())
    }

    fn starter_column(&self, starter: Starter, column: &mut Name) -> DbResult<()> {
        if super::rowid_name(column.as_str()) {
            *column = Name::exact("id".into());
        }
        if !starter
            .columns()
            .iter()
            .any(|known| known.eq_ignore_ascii_case(column.as_str()))
        {
            return Err(refuse(format!("no such column: {}", column.as_str())));
        }
        Ok(())
    }

    fn assignments(
        &self,
        sets: &mut [turso_ast::Set],
        scope: &Scope,
        starter: Option<Starter>,
    ) -> DbResult<()> {
        for set in sets {
            if let Some(starter) = starter {
                for column in &mut set.col_names {
                    self.starter_column(starter, column)?;
                }
            }
            self.expr(&mut set.expr, scope)?;
        }
        Ok(())
    }

    fn upsert(
        &self,
        mut upsert: Option<&mut turso_ast::Upsert>,
        scope: &Scope,
        starter: Option<Starter>,
    ) -> DbResult<()> {
        while let Some(clause) = upsert {
            if let Some(index) = &mut clause.index {
                self.sorted(&mut index.targets, scope)?;
                self.optional(&mut index.where_clause, scope)?;
            }
            if let turso_ast::UpsertDo::Set { sets, where_clause } = &mut clause.do_clause {
                self.assignments(sets, scope, starter)?;
                self.optional(where_clause, scope)?;
            }
            upsert = clause.next.as_deref_mut();
        }
        Ok(())
    }

    fn returning(
        &self,
        columns: &mut Vec<ResultColumn>,
        scope: &Scope,
        starter: Option<Starter>,
    ) -> DbResult<()> {
        if let Some(starter) = starter {
            expand_returning_star(columns, starter);
        }
        self.result_columns(columns, scope)
    }

    fn guard(&self, target: &QualifiedName, filter: &mut Option<Box<Expr>>) {
        use turso_ast::{Literal, Operator};
        let tenant = Box::new(Expr::Binary(
            Box::new(Expr::Qualified(
                target.alias.clone().unwrap_or_else(|| target.name.clone()),
                Name::exact("thread_id".into()),
            )),
            Operator::Equals,
            Box::new(Expr::Literal(Literal::String(super::sql_text(self.tenant)))),
        ));
        *filter = Some(match filter.take() {
            Some(other) => Box::new(Expr::Binary(
                tenant,
                Operator::And,
                Box::new(Expr::Parenthesized(vec![other])),
            )),
            None => tenant,
        });
    }
}

pub(super) fn expand_returning_star(columns: &mut Vec<ResultColumn>, starter: Starter) {
    let original = std::mem::take(columns);
    for column in original {
        if matches!(column, ResultColumn::Star) {
            columns.extend(starter.columns().iter().map(|name| {
                ResultColumn::Expr(
                    Box::new(Expr::Id(Name::exact((*name).into()))),
                    Some(As::As(Name::exact((*name).into()))),
                )
            }));
        } else {
            columns.push(column);
        }
    }
}

fn relations(from: &FromClause, scope: &Scope) -> Vec<Relation> {
    let mut out = Vec::new();
    for relation in std::iter::once(from.select.as_ref())
        .chain(from.joins.iter().map(|join| join.table.as_ref()))
    {
        let (name, alias, starter, main_relation) = match relation {
            SelectTable::Table(table, alias, _) => (
                table.name.clone(),
                alias,
                if scope.shadows(table) {
                    None
                } else {
                    Starter::from_logical(table.name.as_str())
                },
                !scope.shadows(table)
                    && alias.as_ref().is_none_or(|alias| {
                        alias
                            .name()
                            .as_str()
                            .eq_ignore_ascii_case(table.name.as_str())
                    }),
            ),
            SelectTable::TableCall(table, _, alias) => (table.name.clone(), alias, None, false),
            SelectTable::Sub(from, None) => {
                out.extend(relations(from, scope));
                continue;
            }
            SelectTable::Sub(_, alias) | SelectTable::Select { alias, .. } => {
                (Name::empty(), alias, None, false)
            }
        };
        out.push(Relation {
            alias: alias.as_ref().map_or(name, |alias| alias.name().clone()),
            rendered: None,
            main_relation,
            starter,
            raw: false,
        });
    }
    out
}

fn relation_column(name: &mut Name, relation: &Relation) -> DbResult<()> {
    if relation.starter.is_some() && super::rowid_name(name.as_str()) {
        *name = Name::exact("id".into());
    } else if relation.raw && name.as_str().eq_ignore_ascii_case("thread_id") {
        return Err(refuse("no such column: thread_id"));
    }
    Ok(())
}

fn target_relation(target: &QualifiedName, starter: Option<Starter>) -> Relation {
    Relation {
        alias: target.alias.clone().unwrap_or_else(|| target.name.clone()),
        rendered: None,
        main_relation: target
            .alias
            .as_ref()
            .is_none_or(|alias| alias.as_str().eq_ignore_ascii_case(target.name.as_str())),
        starter,
        raw: starter.is_some(),
    }
}

impl Resolver<'_> {
    fn logical_name(&self, name: &mut Name) -> DbResult<()> {
        let object = self
            .objects
            .iter()
            .find(|object| name.as_str().eq_ignore_ascii_case(&object.physical_name()))
            .ok_or_else(|| refuse("the registered thread schema cannot be rendered"))?;
        *name = quoted(&object.name);
        Ok(())
    }

    fn logical_relation(&self, source: &mut SelectTable, scope: &Scope) -> DbResult<()> {
        match source {
            SelectTable::Table(table, _, indexed) => {
                if !scope.shadows(table) {
                    self.logical_name(&mut table.name)?;
                }
                if let Some(turso_ast::Indexed::IndexedBy(name)) = indexed {
                    self.logical_name(name)?;
                }
            }
            SelectTable::Select { select, alias, .. } => {
                if let Some(starter) = super::verify::starter_projection(select, self.tenant) {
                    let name = QualifiedName::fullname(
                        Name::exact("main".into()),
                        quoted(starter.logical()),
                    );
                    *source = SelectTable::Table(name, alias.clone(), None);
                } else {
                    self.select(select, scope)?;
                }
            }
            SelectTable::Sub(from, _) => self.resolve_from(from, scope)?,
            SelectTable::TableCall(_, args, _) => {
                for arg in args {
                    self.expr(arg, scope)?;
                }
            }
        }
        Ok(())
    }
}
