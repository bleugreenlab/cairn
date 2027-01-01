use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::Post;

pub async fn attach_routing(orch: &Orchestrator, posts: &mut [Post]) {
    let subjects: Vec<String> = posts
        .iter()
        .map(|post| cairn_core::internal::orchestrator::wakes::post_uri(post.id))
        .collect();
    let routed = match crate::feedback::routings_for_subjects(
        orch,
        cairn_core::internal::orchestrator::wakes::POST_CREATED,
        &subjects,
    )
    .await
    {
        Ok(routed) => routed,
        Err(error) => {
            log::warn!("could not read post routing: {error}");
            return;
        }
    };
    for (post, subject) in posts.iter_mut().zip(&subjects) {
        post.routing = routed.get(subject).cloned().unwrap_or_default();
    }
}
