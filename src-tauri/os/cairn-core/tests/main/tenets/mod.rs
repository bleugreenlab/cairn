mod evidence;
mod structure_tests;
mod tests;

async fn answer_with(
    db: &cairn_core_base::storage::LocalDb,
    number: i64,
    answer: cairn_tenets::Answer,
) -> Result<cairn_tenets::Answered, String> {
    cairn_tenets::testing::answer_with(
        db,
        std::sync::Arc::new(cairn_core::attention_host::CoreRecipients),
        number,
        answer,
    )
    .await
}
