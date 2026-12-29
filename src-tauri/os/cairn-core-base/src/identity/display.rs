use cairn_common::identity::display::{PrincipalAliases, PrincipalDisplay};
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};

use crate::storage::{LocalDb, RowExt};
use cairn_db::models::{Issue, Post, PostComment};

pub async fn principal_aliases(local: &LocalDb) -> PrincipalAliases {
    let mut aliases = PrincipalAliases::default();
    for (device_id, name) in enrolled_device_names(local).await {
        aliases = aliases.with_device(device_id, name);
    }
    if let Some(device_id) = local_device_id(local).await {
        aliases = aliases.with_device(device_id, crate::account::device::machine_device_name());
    }
    aliases
}

pub trait Attributed {
    fn author(&self) -> Option<&PrincipalRef>;
    fn appearance(&self) -> Option<&AppearanceSnapshot> {
        None
    }
    fn set_author_display(&mut self, display: PrincipalDisplay);
}

impl Attributed for Issue {
    fn author(&self) -> Option<&PrincipalRef> {
        self.author.as_ref()
    }
    fn set_author_display(&mut self, display: PrincipalDisplay) {
        self.author_display = Some(display);
    }
}

impl Attributed for Post {
    fn author(&self) -> Option<&PrincipalRef> {
        Some(&self.author)
    }
    fn appearance(&self) -> Option<&AppearanceSnapshot> {
        Some(&self.appearance)
    }
    fn set_author_display(&mut self, display: PrincipalDisplay) {
        self.author_display = Some(display);
    }
}

impl Attributed for PostComment {
    fn author(&self) -> Option<&PrincipalRef> {
        Some(&self.author)
    }
    fn appearance(&self) -> Option<&AppearanceSnapshot> {
        Some(&self.appearance)
    }
    fn set_author_display(&mut self, display: PrincipalDisplay) {
        self.author_display = Some(display);
    }
}

pub async fn resolve_author_displays<T: Attributed>(local: &LocalDb, rows: &mut [T]) {
    if rows.iter().all(|row| row.author().is_none()) {
        return;
    }
    let aliases = principal_aliases(local).await;
    for row in rows.iter_mut() {
        if row.author().is_none() {
            continue;
        }
        let display = aliases.display(row.author(), row.appearance());
        row.set_author_display(display);
    }
}

pub async fn resolve_author_display<T: Attributed>(local: &LocalDb, row: &mut T) {
    resolve_author_displays(local, std::slice::from_mut(row)).await;
}

pub async fn display_for(
    local: &LocalDb,
    principal: Option<&PrincipalRef>,
    appearance: Option<&AppearanceSnapshot>,
) -> PrincipalDisplay {
    principal_aliases(local)
        .await
        .display(principal, appearance)
}

async fn enrolled_device_names(local: &LocalDb) -> Vec<(String, String)> {
    local
        .query_all(
            "SELECT device_id, COALESCE(executor_name, remote_display_name) FROM executor_enrollments \
             WHERE (revoked_at IS NULL AND executor_name IS NOT NULL) \
                OR (device_kind = 'remote_client' AND remote_display_name IS NOT NULL) \
             ORDER BY updated_at ASC",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap_or_default()
}

async fn local_device_id(local: &LocalDb) -> Option<String> {
    local
        .query_all(
            "SELECT device_id FROM anon_device WHERE singleton = 1",
            (),
            |row| row.text(0),
        )
        .await
        .ok()?
        .into_iter()
        .next()
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOCAL: &str = "77bcd7b1-b309-45c2-936b-df0fa904379c";
    const ENROLLED: &str = "c0ffee00-dead-4bee-9999-000000000001";

    fn machine(device_id: &str) -> PrincipalRef {
        PrincipalRef::Machine {
            device_id: device_id.into(),
        }
    }

    async fn seeded_db(name: &str) -> LocalDb {
        let db = crate::storage::migrated_test_db(name).await;
        db.execute_script(format!(
            "INSERT INTO anon_device(device_id, created_at, updated_at) VALUES('{LOCAL}', 1, 1);
             INSERT INTO executor_enrollments(device_kind, enrolled_endpoint_id, device_id,
                 runner_device_id, credential_hash, enrolled_at, updated_at, expires_at,
                 executor_name)
             VALUES('executor', 'e-1', '{ENROLLED}', '{LOCAL}', 'hash-1', 1, 1, 999, 'linux-box');"
        ))
        .await
        .unwrap();
        db
    }

    #[tokio::test]
    async fn this_installation_and_its_executors_resolve_to_names() {
        let db = seeded_db("principal-aliases-known.db").await;
        let aliases = principal_aliases(&db).await;

        assert_eq!(
            aliases.display(Some(&machine(LOCAL)), None).label,
            crate::account::device::machine_device_name()
        );
        assert_eq!(
            aliases.display(Some(&machine(ENROLLED)), None).label,
            "linux-box"
        );
    }

    #[tokio::test]
    async fn a_foreign_device_stays_its_own_id() {
        let db = seeded_db("principal-aliases-foreign.db").await;
        let foreign = "aaaaaaaa-1111-4222-8333-444444444444";
        let display = principal_aliases(&db)
            .await
            .display(Some(&machine(foreign)), None);

        assert_eq!(display.detail, foreign);
    }

    #[tokio::test]
    async fn the_local_presence_name_outranks_an_enrollment_name() {
        let db = crate::storage::migrated_test_db("principal-aliases-precedence.db").await;
        db.execute_script(format!(
            "INSERT INTO anon_device(device_id, created_at, updated_at) VALUES('{LOCAL}', 1, 1);
             INSERT INTO executor_enrollments(device_kind, enrolled_endpoint_id, device_id,
                 runner_device_id, credential_hash, enrolled_at, updated_at, expires_at,
                 executor_name)
             VALUES('executor', 'e-1', '{LOCAL}', '{LOCAL}', 'hash-1', 1, 1, 999, 'self-enrolled');"
        ))
        .await
        .unwrap();

        assert_eq!(
            principal_aliases(&db)
                .await
                .display(Some(&machine(LOCAL)), None)
                .label,
            crate::account::device::machine_device_name()
        );
    }

    #[tokio::test]
    async fn missing_registries_resolve_nothing() {
        let db = crate::storage::migrated_test_db("principal-aliases-empty.db").await;
        let display = principal_aliases(&db)
            .await
            .display(Some(&machine(LOCAL)), None);

        assert_eq!(display.detail, LOCAL);
        assert_eq!(display.label, "77bcd7b1…");
    }
}
