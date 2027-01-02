use cairn_common::query::QueryParam;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::paging::ReadLimits;
use cairn_platform::stack::off_frame;
use cairn_uri::CairnResource;

use crate::common::reject_query_params;

pub(super) async fn render(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    params: Vec<QueryParam>,
) -> Result<String, String> {
    let body = match resource.clone() {
        CairnResource::Inference
        | CairnResource::InferenceProfiles
        | CairnResource::InferenceDeployments
        | CairnResource::InferenceDeployment { .. }
        | CairnResource::InferencePools
        | CairnResource::InferenceRequests
        | CairnResource::InferenceModels
        | CairnResource::InferenceModel { .. }
        | CairnResource::InferenceProfile { .. }
        | CairnResource::InferenceVerifications
        | CairnResource::InferenceVerification { .. } => {
            off_frame(|| async move {
                match cairn_inference_host::inference_view::load_view(orch).await {
                    Err(error) => Err(format!("cairn://inference is unavailable: {error}")),
                    Ok(view) => match resource {
                        CairnResource::Inference => crate::inference::render_index(&view, &params),
                        CairnResource::InferenceProfiles => {
                            crate::inference::render_profiles(&view, &params)
                        }
                        CairnResource::InferenceDeployments => {
                            crate::inference::render_deployments(&view, &params)
                        }
                        CairnResource::InferenceDeployment { id } => {
                            crate::inference::render_deployment(&view, id.as_str(), &params)
                        }
                        CairnResource::InferenceRequests => {
                            crate::inference::render_requests(&view, &params)
                        }
                        CairnResource::InferenceModels => {
                            crate::inference::render_models(&view, &params)
                        }
                        CairnResource::InferenceModel { name } => {
                            crate::inference::render_model(&view, name, &params)
                        }
                        CairnResource::InferenceProfile { id } => {
                            crate::inference::render_profile(&view, id, &params)
                        }
                        CairnResource::InferenceVerifications => {
                            crate::inference::render_verifications(&view, &params)
                        }
                        CairnResource::InferenceVerification { id } => {
                            crate::inference::render_verification(&view, id, &params)
                        }
                        _ => crate::inference::render_pools(&view, &params),
                    },
                }
            })
            .await?
        }
        CairnResource::InferenceModelFiles { name } => {
            off_frame(|| async move {
                crate::inference_generate::render_model_files(orch, &name, &params).await
            })
            .await?
        }
        CairnResource::InferencePoolHardware { pool } => {
            off_frame(|| async move {
                crate::inference_generate::render_pool_hardware(orch, &pool, &params).await
            })
            .await?
        }
        CairnResource::InferenceFit => {
            off_frame(|| async move { crate::inference_generate::render_fit(orch, &params).await })
                .await?
        }
        CairnResource::InferenceTemplates => {
            off_frame(
                || async move { crate::inference_generate::render_templates(orch, &params).await },
            )
            .await?
        }
        CairnResource::InferenceTemplate { id } => {
            off_frame(|| async move {
                crate::inference_generate::render_template(orch, &id, &params).await
            })
            .await?
        }
        CairnResource::InferenceGenerations => {
            off_frame(|| async move {
                crate::inference_generate::render_generations(orch, &params).await
            })
            .await?
        }
        CairnResource::InferenceGeneration { id } => {
            off_frame(|| async move {
                crate::inference_generate::render_generation(orch, &id, &params).await
            })
            .await?
        }
        CairnResource::InferenceRuns => {
            off_frame(|| async move { crate::inference_run::render_runs(orch, &params).await })
                .await?
        }
        CairnResource::InferenceRun { id } => {
            off_frame(|| async move { crate::inference_run::render_run(orch, id, &params).await })
                .await?
        }
        CairnResource::Models => match reject_query_params("cairn://models", &params) {
            Some(error) => return Err(error),
            None => crate::models::render_index(),
        },
        CairnResource::ModelsCatalog => crate::models::render_catalog(orch, &params)?,
        CairnResource::ModelsDecide => {
            match reject_query_params("cairn://models/decide", &params) {
                Some(error) => return Err(error),
                None => crate::models::render_decide(
                    orch,
                    &orch.model_setting_standing(
                        cairn_core::internal::orchestrator::model_defaults::ModelSetting::Decision,
                    ),
                )?,
            }
        }
        CairnResource::ModelsEmbed => match reject_query_params("cairn://models/embed", &params) {
            Some(error) => return Err(error),
            None => crate::models::render_embed(orch)?,
        },
        CairnResource::ModelsComplete => {
            match reject_query_params("cairn://models/complete", &params) {
                Some(error) => return Err(error),
                None => crate::models::render_complete(orch)?,
            }
        }
        CairnResource::ModelsImage => match reject_query_params("cairn://models/image", &params) {
            Some(error) => return Err(error),
            None => crate::models::render_media(
                orch,
                cairn_models::types::catalog::VerbKind::Image,
                &orch.model_setting_standing(
                    cairn_core::internal::orchestrator::model_defaults::ModelSetting::Image,
                ),
            )?,
        },
        CairnResource::ModelsSpeak => match reject_query_params("cairn://models/speak", &params) {
            Some(error) => return Err(error),
            None => crate::models::render_media(
                orch,
                cairn_models::types::catalog::VerbKind::Speak,
                &orch.model_setting_standing(
                    cairn_core::internal::orchestrator::model_defaults::ModelSetting::Speech,
                ),
            )?,
        },
        CairnResource::ModelsAccounts => {
            off_frame(|| async move {
                let failed = orch.recent_failed_sign_ins().await;
                crate::models::render_accounts(
                    orch,
                    &params,
                    &orch.pending_provider_sign_ins(),
                    &failed,
                )
            })
            .await?
        }
        CairnResource::ModelsAccount { id } => {
            off_frame(|| async move {
                match reject_query_params("cairn://models/accounts/{id}", &params) {
                    Some(error) => Err(error),
                    None => {
                        let sign_ins = crate::models::AccountSignIns {
                            pending: orch.pending_provider_sign_ins(),
                            history: orch.account_sign_in_history(&id).await,
                            agy_login_warning: orch.agy_login_warning(),
                        };
                        crate::models::render_account(orch, &id, &sign_ins)
                    }
                }
            })
            .await?
        }
        CairnResource::ModelsUsage => {
            off_frame(|| async move {
                match crate::usage_capacity::capacity_query(&params) {
                    Some(Err(error)) => Err(error),
                    Some(Ok(query)) => crate::usage_capacity::read_capacity(orch, &query).await,
                    None => match crate::models::usage_history_query(&params) {
                        None => crate::models::render_usage(
                            orch,
                            &params,
                            ReadLimits::for_request(request),
                        ),
                        Some(Err(error)) => Err(error),
                        Some(Ok(query)) => {
                            match cairn_db::storage::usage_readings::list_usage_readings(
                                &orch.db.local,
                                &query.account,
                                query.window.as_deref(),
                                query.since(chrono::Utc::now().timestamp()),
                            )
                            .await
                            {
                                Ok(rows) => Ok(crate::models::render_usage_history(
                                    &query,
                                    &rows,
                                    ReadLimits::for_request(request),
                                )),
                                Err(error) => Err(format!("Usage history is unavailable: {error}")),
                            }
                        }
                    },
                }
            })
            .await?
        }
        CairnResource::ModelsSpend => {
            off_frame(|| async move { crate::spend::read_spend(orch, &params).await }).await?
        }
        CairnResource::ModelsLadder => {
            crate::models::render_ladder(&params, || orch.models_ladder(None))?
        }
        CairnResource::ModelsSelection => {
            crate::models::render_selection(&params, |allotment, verb| {
                orch.preview_selection(None, allotment.as_deref(), verb)
            })?
        }
        CairnResource::ModelsEmbeddings => {
            off_frame(|| async move {
                crate::models::render_embeddings(&orch.embedding_status().await, &params)
            })
            .await?
        }
        CairnResource::ModelsSessions => {
            match reject_query_params("cairn://models/sessions", &params) {
                Some(error) => return Err(error),
                None => crate::models::render_sessions(orch),
            }
        }
        CairnResource::ModelsClients => {
            off_frame(|| async move {
                match reject_query_params("cairn://models/clients", &params) {
                    Some(error) => Err(error),
                    None => crate::models::render_clients(orch, None).await,
                }
            })
            .await?
        }
        CairnResource::ModelsClientMessages { id } => {
            off_frame(|| async move {
                let unknown: Vec<&str> = params
                    .iter()
                    .map(|param| param.key.as_str())
                    .filter(|key| *key != "since" && *key != "limit")
                    .collect();
                let unknown = (!unknown.is_empty()).then(|| {
                    format!(
                        "cairn://models/clients/{{id}}/messages takes since and limit, not: {}",
                        unknown.join(", ")
                    )
                });
                match (
                    unknown,
                    crate::common::parse_optional_i64_param(&params, "since"),
                    crate::common::parse_optional_i64_param(&params, "limit"),
                ) {
                    (Some(error), _, _) | (_, Err(error), _) | (_, _, Err(error)) => Err(error),
                    (None, Ok(since), Ok(limit)) => {
                        cairn_core::messages::client_inbox::render(
                            orch,
                            &id,
                            since,
                            limit,
                            ReadLimits::for_request(request),
                        )
                        .await
                    }
                }
            })
            .await?
        }
        CairnResource::ModelsClient { id } => {
            off_frame(|| async move {
                match reject_query_params("cairn://models/clients/{id}", &params) {
                    Some(error) => Err(error),
                    None => crate::models::render_clients(orch, Some(&id)).await,
                }
            })
            .await?
        }
        CairnResource::ModelsSession { id } => {
            match reject_query_params("cairn://models/sessions/{id}", &params) {
                Some(error) => return Err(error),
                None => crate::models::render_session(orch, &id)?,
            }
        }
        other => unreachable!("{other:?} is not routed to the models bodies"),
    };
    Ok(body)
}
