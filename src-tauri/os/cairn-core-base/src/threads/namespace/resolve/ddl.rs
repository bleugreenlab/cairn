use cairn_db::storage::TrackedConnection;
use turso_ast::*;

use super::*;
use crate::threads::namespace::{
    allocate_object, rename_object, render_sql, retire_object, verify, Mode,
};

pub(in crate::threads::namespace) async fn execute(
    conn: &TrackedConnection,
    stmt: Stmt,
    tenant: &str,
    objects: &[Object],
) -> DbResult<u64> {
    let Some(prepared) = prepare(conn, stmt, tenant, objects).await? else {
        return Ok(0);
    };
    let changed = conn.execute(prepared.sql.as_str(), ()).await?;
    if let Some(object) = prepared.retired {
        retire_object(conn, tenant, object).await?;
    }
    Ok(changed)
}

pub(in crate::threads::namespace) struct PreparedDdl<'a> {
    pub(in crate::threads::namespace) sql: String,
    retired: Option<&'a Object>,
}

pub(in crate::threads::namespace) async fn prepare<'a>(
    conn: &TrackedConnection,
    mut stmt: Stmt,
    tenant: &str,
    objects: &'a [Object],
) -> DbResult<Option<PreparedDdl<'a>>> {
    let mut snapshot = objects.to_vec();
    let mut retired = None;
    match &mut stmt {
        Stmt::CreateTable {
            temporary,
            if_not_exists,
            tbl_name,
            ..
        } => {
            require_permanent(*temporary)?;
            if !create(
                conn,
                tenant,
                &mut snapshot,
                tbl_name,
                ObjectKind::Table,
                None,
                *if_not_exists,
            )
            .await?
            {
                return Ok(None);
            }
        }
        Stmt::CreateView {
            temporary,
            if_not_exists,
            view_name,
            ..
        } => {
            require_permanent(*temporary)?;
            if !create(
                conn,
                tenant,
                &mut snapshot,
                view_name,
                ObjectKind::View,
                None,
                *if_not_exists,
            )
            .await?
            {
                return Ok(None);
            }
        }
        Stmt::CreateIndex {
            if_not_exists,
            idx_name,
            tbl_name,
            ..
        } => {
            let table = owned(objects, tbl_name, &[ObjectKind::Table])?;
            let parent = table.n;
            *tbl_name = quoted(&table.physical_name());
            if !create(
                conn,
                tenant,
                &mut snapshot,
                idx_name,
                ObjectKind::Index,
                Some(parent),
                *if_not_exists,
            )
            .await?
            {
                return Ok(None);
            }
        }
        Stmt::CreateTrigger {
            temporary,
            if_not_exists,
            trigger_name,
            tbl_name,
            ..
        } => {
            require_permanent(*temporary)?;
            check_schema(tbl_name)?;
            let table = owned(
                objects,
                &tbl_name.name,
                &[ObjectKind::Table, ObjectKind::View],
            )?;
            let parent = table.n;
            *tbl_name = QualifiedName::single(quoted(&table.physical_name()));
            if !create(
                conn,
                tenant,
                &mut snapshot,
                trigger_name,
                ObjectKind::Trigger,
                Some(parent),
                *if_not_exists,
            )
            .await?
            {
                return Ok(None);
            }
        }
        Stmt::AlterTable(AlterTable { name, body }) => {
            check_schema(name)?;
            let object = owned(objects, &name.name, &[ObjectKind::Table])?;
            if let AlterTableBody::RenameTo(name) = body {
                admissible_name(name)?;
                if objects
                    .iter()
                    .any(|other| other.name.eq_ignore_ascii_case(name.as_str()))
                {
                    return Err(refuse(format!(
                        "there is already another table or index with this name: {}",
                        name.as_str()
                    )));
                }
                rename_object(conn, tenant, object, name.as_str()).await?;
                return Ok(None);
            }
            physical(name, object);
        }
        Stmt::DropTable {
            if_exists,
            tbl_name,
        } => {
            retired = drop_target(objects, tbl_name, ObjectKind::Table, *if_exists)?;
        }
        Stmt::DropIndex {
            if_exists,
            idx_name,
        } => {
            retired = drop_target(objects, idx_name, ObjectKind::Index, *if_exists)?;
        }
        Stmt::DropTrigger {
            if_exists,
            trigger_name,
        } => {
            retired = drop_target(objects, trigger_name, ObjectKind::Trigger, *if_exists)?;
        }
        Stmt::DropView {
            if_exists,
            view_name,
        } => {
            retired = drop_target(objects, view_name, ObjectKind::View, *if_exists)?;
        }
        _ => return Err(refuse("unsupported thread SQL schema change")),
    }
    if matches!(
        stmt,
        Stmt::DropTable { .. }
            | Stmt::DropIndex { .. }
            | Stmt::DropTrigger { .. }
            | Stmt::DropView { .. }
    ) && retired.is_none()
    {
        return Ok(None);
    }

    let sql = resolve_body(stmt, tenant, &snapshot)?;
    Ok(Some(PreparedDdl { sql, retired }))
}

pub(in crate::threads::namespace) fn resolve_body(
    mut stmt: Stmt,
    tenant: &str,
    objects: &[Object],
) -> DbResult<String> {
    let resolver = Resolver {
        tenant,
        objects,
        catalog: None,
        missing_catalog: None,
        reverse: false,
        persistent: true,
    };
    rewrite_body(&resolver, &mut stmt)?;
    let sql = render_sql(&Cmd::Stmt(stmt))?;
    verify::verify(&sql, Mode::Schema, tenant, objects)?;
    Ok(sql)
}

fn require_permanent(temporary: bool) -> DbResult<()> {
    if temporary {
        Err(refuse("TEMP schema is not available to thread SQL"))
    } else {
        Ok(())
    }
}

fn admissible_name(name: &Name) -> DbResult<()> {
    let original = name.as_str();
    let naming = original.to_ascii_lowercase();
    if Starter::from_logical(original).is_some()
        || naming.starts_with("_cairn_")
        || naming == "cairn_schema_migrations"
    {
        return Err(refuse(format!(
            "`{original}` is app-contract schema — INSERT, UPDATE, and DELETE its rows, but its shape is Cairn's"
        )));
    }
    if naming.starts_with("sqlite_") || naming.starts_with("__turso") {
        return Err(refuse(format!(
            "object name reserved for internal use: {original}"
        )));
    }
    Ok(())
}

fn owned<'a>(objects: &'a [Object], name: &Name, kinds: &[ObjectKind]) -> DbResult<&'a Object> {
    admissible_name(name)?;
    objects
        .iter()
        .find(|object| {
            kinds.contains(&object.kind) && object.name.eq_ignore_ascii_case(name.as_str())
        })
        .ok_or_else(|| refuse(format!("no such {}: {}", kinds[0].as_str(), name.as_str())))
}

fn physical(name: &mut QualifiedName, object: &Object) {
    *name = QualifiedName::fullname(Name::exact("main".into()), quoted(&object.physical_name()));
}

async fn create(
    conn: &TrackedConnection,
    tenant: &str,
    objects: &mut Vec<Object>,
    name: &mut QualifiedName,
    kind: ObjectKind,
    of_table: Option<i64>,
    if_not_exists: bool,
) -> DbResult<bool> {
    check_schema(name)?;
    admissible_name(&name.name)?;
    let logical = name.name.as_str();
    if let Some(existing) = objects
        .iter()
        .find(|object| object.name.eq_ignore_ascii_case(logical))
    {
        if if_not_exists && existing.kind == kind {
            return Ok(false);
        }
        return Err(refuse(format!(
            "{} {logical} already exists",
            existing.kind.as_str()
        )));
    }
    let object = allocate_object(conn, tenant, logical, kind, of_table).await?;
    physical(name, &object);
    objects.push(object);
    Ok(true)
}

fn drop_target<'a>(
    objects: &'a [Object],
    name: &mut QualifiedName,
    kind: ObjectKind,
    if_exists: bool,
) -> DbResult<Option<&'a Object>> {
    check_schema(name)?;
    admissible_name(&name.name)?;
    let object = match owned(objects, &name.name, &[kind]) {
        Ok(object) => object,
        Err(_) if if_exists => return Ok(None),
        Err(error) => return Err(error),
    };
    physical(name, object);
    Ok(Some(object))
}

fn rewrite_body(resolver: &Resolver<'_>, stmt: &mut Stmt) -> DbResult<()> {
    let scope = &Scope::default();
    match stmt {
        Stmt::CreateView { select, .. }
        | Stmt::CreateTable {
            body: CreateTableBody::AsSelect(select),
            ..
        } => {
            resolver.read(select)?;
        }
        Stmt::CreateTable {
            body:
                CreateTableBody::ColumnsAndConstraints {
                    columns,
                    constraints,
                    options,
                },
            ..
        } => {
            if options.contains_without_rowid() {
                return Err(refuse("WITHOUT ROWID is not available to thread SQL"));
            }
            for column in columns {
                rewrite_column(resolver, column)?;
            }
            for constraint in constraints {
                match &mut constraint.constraint {
                    TableConstraint::ForeignKey { clause, .. } => {
                        rewrite_foreign_key(resolver, clause)?
                    }
                    TableConstraint::Check { expr, .. } => resolver.expr(expr, scope)?,
                    TableConstraint::PrimaryKey {
                        columns,
                        conflict_clause,
                        ..
                    }
                    | TableConstraint::Unique {
                        columns,
                        conflict_clause,
                    } => {
                        resolver.conflict(*conflict_clause)?;
                        resolver.sorted(columns, scope)?;
                    }
                }
            }
        }
        Stmt::AlterTable(AlterTable { body, .. }) => match body {
            AlterTableBody::AddColumn(column) => rewrite_column(resolver, column)?,
            AlterTableBody::DropColumn(_) | AlterTableBody::RenameColumn { .. } => {}
            _ => return Err(refuse("unsupported thread ALTER TABLE action")),
        },
        Stmt::CreateIndex {
            using,
            with_clause,
            columns,
            where_clause,
            ..
        } => {
            if using.is_some() || !with_clause.is_empty() {
                return Err(refuse("index modules are not available to thread SQL"));
            }
            resolver.sorted(columns, scope)?;
            resolver.optional(where_clause, scope)?;
        }
        Stmt::CreateTrigger {
            when_clause,
            commands,
            ..
        } => {
            resolver.optional(when_clause, scope)?;
            for command in commands {
                rewrite_trigger(resolver, command, scope)?;
            }
        }
        Stmt::DropTable { .. }
        | Stmt::DropView { .. }
        | Stmt::DropIndex { .. }
        | Stmt::DropTrigger { .. } => {}
        _ => return Err(refuse("unsupported thread SQL schema change")),
    }
    Ok(())
}

fn rewrite_column(resolver: &Resolver<'_>, column: &mut ColumnDefinition) -> DbResult<()> {
    let scope = &Scope::default();
    for constraint in &mut column.constraints {
        match &mut constraint.constraint {
            ColumnConstraint::ForeignKey { clause, .. } => rewrite_foreign_key(resolver, clause)?,
            ColumnConstraint::Check { expr, .. }
            | ColumnConstraint::Default(expr)
            | ColumnConstraint::Generated { expr, .. } => resolver.expr(expr, scope)?,
            ColumnConstraint::PrimaryKey {
                conflict_clause, ..
            }
            | ColumnConstraint::NotNull {
                conflict_clause, ..
            }
            | ColumnConstraint::Unique(conflict_clause) => resolver.conflict(*conflict_clause)?,
            ColumnConstraint::Collate { .. } => {}
            ColumnConstraint::Identity(_) => return Err(refuse("unsupported column identity")),
        }
    }
    Ok(())
}

fn rewrite_foreign_key(resolver: &Resolver<'_>, clause: &mut ForeignKeyClause) -> DbResult<()> {
    if Starter::from_logical(clause.tbl_name.as_str()).is_some() {
        return Err(refuse(
            "a custom thread table cannot reference a starter record with a foreign key",
        ));
    }
    let object = owned(resolver.objects, &clause.tbl_name, &[ObjectKind::Table])?;
    clause.tbl_name = quoted(&object.physical_name());
    Ok(())
}

fn rewrite_trigger(
    resolver: &Resolver<'_>,
    command: &mut TriggerCmd,
    scope: &Scope,
) -> DbResult<()> {
    let target = |name: &mut Name| {
        let name_ref = owned(
            resolver.objects,
            name,
            &[ObjectKind::Table, ObjectKind::View],
        )?;
        *name = quoted(&name_ref.physical_name());
        Ok::<_, DbError>(())
    };
    match command {
        TriggerCmd::Update {
            or_conflict,
            tbl_name,
            sets,
            from,
            where_clause,
        } => {
            resolver.conflict(*or_conflict)?;
            let (relation, starter) = trigger_target(resolver, tbl_name)?;
            let mut local = vec![relation];
            if let Some(from) = from {
                local.extend(relations(from, scope));
            }
            let scope = &scope.enter(local);
            if let Some(from) = from {
                resolver.resolve_from(from, scope)?;
            }
            resolver.assignments(sets, scope, starter)?;
            resolver.optional(where_clause, scope)?;
            if starter.is_some() {
                resolver.guard(&QualifiedName::single(tbl_name.clone()), where_clause);
            }
        }
        TriggerCmd::Delete {
            tbl_name,
            where_clause,
        } => {
            let (relation, starter) = trigger_target(resolver, tbl_name)?;
            let scope = &scope.enter(vec![relation]);
            resolver.optional(where_clause, scope)?;
            if starter.is_some() {
                resolver.guard(&QualifiedName::single(tbl_name.clone()), where_clause);
            }
        }
        TriggerCmd::Insert {
            tbl_name,
            or_conflict,
            select,
            upsert,
            returning,
            ..
        } => {
            resolver.conflict(*or_conflict)?;
            if let Some(starter) = Starter::from_logical(tbl_name.as_str()) {
                let message = if starter.writable() {
                    "Cairn assigns starter record ids when a write runs, but a stored trigger runs inside the SQL engine. Insert the row in the same thread write as the statement that would have fired the trigger."
                } else {
                    "the thread grant ledger is read-only"
                };
                return Err(refuse(message));
            }
            target(tbl_name)?;
            if !returning.is_empty() {
                return Err(refuse("RETURNING is not available inside a thread trigger"));
            }
            resolver.select(select, scope)?;
            resolver.upsert(upsert.as_deref_mut(), scope, None)?;
        }
        TriggerCmd::Select(select) => resolver.select(select, scope)?,
    }
    Ok(())
}

pub(in crate::threads::namespace) fn logical_schema(
    object: &Object,
    mut command: Cmd,
    objects: &[Object],
    tenant: &str,
) -> DbResult<Cmd> {
    let Cmd::Stmt(stmt) = &mut command else {
        return Err(bad_catalog());
    };
    let reverse = Reverse { objects, tenant };
    match stmt {
        Stmt::CreateTable { tbl_name, .. }
        | Stmt::CreateTrigger {
            trigger_name: tbl_name,
            ..
        }
        | Stmt::CreateView {
            view_name: tbl_name,
            ..
        }
        | Stmt::CreateIndex {
            idx_name: tbl_name, ..
        } => {
            if !tbl_name
                .name
                .as_str()
                .eq_ignore_ascii_case(&object.physical_name())
            {
                return Err(bad_catalog());
            }
            reverse.name(tbl_name)?;
        }
        _ => return Err(bad_catalog()),
    }
    reverse.body(stmt)?;
    Ok(command)
}

fn bad_catalog() -> DbError {
    refuse("the registered thread schema cannot be rendered")
}

struct Reverse<'a> {
    objects: &'a [Object],
    tenant: &'a str,
}

impl Reverse<'_> {
    fn bare(&self, name: &mut Name) -> DbResult<()> {
        let object = self
            .objects
            .iter()
            .find(|object| name.as_str().eq_ignore_ascii_case(&object.physical_name()))
            .ok_or_else(bad_catalog)?;
        *name = quoted(&object.name);
        Ok(())
    }

    fn name(&self, target: &mut QualifiedName) -> DbResult<()> {
        check_schema(target).map_err(|_| bad_catalog())?;
        self.bare(&mut target.name)?;
        target.namespace = None;
        Ok(())
    }

    fn body(&self, stmt: &mut Stmt) -> DbResult<()> {
        let scope = &Scope::default();
        match stmt {
            Stmt::CreateTable {
                body:
                    CreateTableBody::ColumnsAndConstraints {
                        columns,
                        constraints,
                        ..
                    },
                ..
            } => {
                for column in columns {
                    for constraint in &mut column.constraints {
                        match &mut constraint.constraint {
                            ColumnConstraint::ForeignKey { clause, .. } => {
                                self.bare(&mut clause.tbl_name)?
                            }
                            ColumnConstraint::Check { expr, .. }
                            | ColumnConstraint::Default(expr)
                            | ColumnConstraint::Generated { expr, .. } => self.expr(expr, scope)?,
                            _ => {}
                        }
                    }
                }
                for constraint in constraints {
                    match &mut constraint.constraint {
                        TableConstraint::ForeignKey { clause, .. } => {
                            self.bare(&mut clause.tbl_name)?
                        }
                        TableConstraint::Check { expr, .. } => self.expr(expr, scope)?,
                        TableConstraint::PrimaryKey { columns, .. }
                        | TableConstraint::Unique { columns, .. } => {
                            self.sorted(columns, scope)?;
                        }
                    }
                }
            }
            Stmt::CreateTable {
                body: CreateTableBody::AsSelect(select),
                ..
            }
            | Stmt::CreateView { select, .. } => self.select(select, scope)?,
            Stmt::CreateIndex {
                tbl_name,
                columns,
                where_clause,
                ..
            } => {
                self.bare(tbl_name)?;
                self.sorted(columns, scope)?;
                self.optional(where_clause, scope)?;
            }
            Stmt::CreateTrigger {
                tbl_name,
                when_clause,
                commands,
                ..
            } => {
                self.name(tbl_name)?;
                self.optional(when_clause, scope)?;
                for command in commands {
                    match command {
                        TriggerCmd::Select(select) => self.select(select, scope)?,
                        TriggerCmd::Delete {
                            tbl_name,
                            where_clause,
                        } => {
                            let binding = self.trigger_target(tbl_name, where_clause)?;
                            self.optional(where_clause, &scope.enter(vec![binding]))?;
                        }
                        TriggerCmd::Update {
                            tbl_name,
                            sets,
                            from,
                            where_clause,
                            ..
                        } => {
                            let binding = self.trigger_target(tbl_name, where_clause)?;
                            let mut local = vec![binding];
                            if let Some(from) = from {
                                local.extend(relations(from, scope));
                            }
                            let scope = &scope.enter(local);
                            for set in sets {
                                self.expr(&mut set.expr, scope)?;
                            }
                            if let Some(from) = from {
                                self.from(from, scope)?;
                            }
                            self.optional(where_clause, scope)?;
                        }
                        TriggerCmd::Insert {
                            tbl_name,
                            select,
                            upsert,
                            returning,
                            ..
                        } => {
                            self.bare(tbl_name)?;
                            self.select(select, scope)?;
                            self.results(returning, scope)?;
                            self.upsert(upsert.as_deref_mut(), scope)?;
                        }
                    }
                }
            }
            _ => return Err(bad_catalog()),
        }
        Ok(())
    }
}

impl Reverse<'_> {
    fn trigger_target(
        &self,
        name: &mut Name,
        filter: &mut Option<Box<Expr>>,
    ) -> DbResult<Relation> {
        let physical = name.clone();
        if let Some(starter) = Starter::from_physical(name.as_str()) {
            *filter = verify::starter_trigger_filter(self.tenant, name, filter.as_deref())?;
            *name = quoted(starter.logical());
        } else {
            self.bare(name)?;
        }
        Ok(Relation {
            alias: physical,
            rendered: Some(name.clone()),
            main_relation: false,
            starter: None,
            raw: false,
        })
    }

    fn resolver(&self) -> Resolver<'_> {
        Resolver {
            tenant: self.tenant,
            objects: self.objects,
            catalog: None,
            missing_catalog: None,
            reverse: true,
            persistent: false,
        }
    }

    fn expr(&self, expr: &mut Expr, scope: &Scope) -> DbResult<()> {
        self.resolver().expr(expr, scope)
    }

    fn select(&self, select: &mut Select, scope: &Scope) -> DbResult<()> {
        self.resolver().select(select, scope)
    }

    fn from(&self, from: &mut FromClause, scope: &Scope) -> DbResult<()> {
        self.resolver().resolve_from(from, scope)
    }

    fn sorted(&self, columns: &mut [SortedColumn], scope: &Scope) -> DbResult<()> {
        self.resolver().sorted(columns, scope)
    }

    fn optional(&self, expr: &mut Option<Box<Expr>>, scope: &Scope) -> DbResult<()> {
        self.resolver().optional(expr, scope)
    }

    fn results(&self, rows: &mut [ResultColumn], scope: &Scope) -> DbResult<()> {
        self.resolver().result_columns(rows, scope)
    }

    fn upsert(&self, upsert: Option<&mut Upsert>, scope: &Scope) -> DbResult<()> {
        self.resolver().upsert(upsert, scope, None)
    }
}

fn trigger_target(
    resolver: &Resolver<'_>,
    name: &mut Name,
) -> DbResult<(Relation, Option<Starter>)> {
    let starter = Starter::from_logical(name.as_str());
    let physical = if let Some(starter) = starter {
        if !starter.writable() {
            return Err(refuse("the thread grant ledger is read-only"));
        }
        starter.physical().to_owned()
    } else {
        owned(
            resolver.objects,
            name,
            &[ObjectKind::Table, ObjectKind::View],
        )?
        .physical_name()
    };
    let physical = quoted(&physical);
    let logical = std::mem::replace(name, physical.clone());
    Ok((
        Relation {
            alias: logical,
            rendered: Some(physical),
            main_relation: false,
            starter,
            raw: starter.is_some(),
        },
        starter,
    ))
}
