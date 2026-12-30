use cairn_buckets::BucketActor;
use cairn_common::protocol::{RefusalClass, CALLBACK_ORIGIN_KEY};
use cairn_core::internal::callback::dispatch_types::DispatchOutput;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::security::{Crossing, DeliveredGrant, ObservedSafe, GRANT_DELIVERY_SLOT};

const NOT_A_TOOL: &str =
    "a transfer ticket is redeemed by the `cairn bucket` command itself; no tool call redeems one";

pub(crate) async fn redeem(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> ObservedSafe<DispatchOutput> {
    let output = match delivered(orch, request).await {
        Ok(output) => output,
        Err((refusal, class)) => ObservedSafe::observe(
            DispatchOutput::refused(refusal, class),
            Crossing::FinalResponse,
        ),
    };
    for report in output.reports(request.run_id.as_deref(), Some(&request.tool)) {
        report.log();
    }
    output
}

async fn delivered(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<ObservedSafe<DispatchOutput>, (String, RefusalClass)> {
    let from_cli = request
        .payload
        .get(CALLBACK_ORIGIN_KEY)
        .and_then(serde_json::Value::as_str)
        == Some("cli");
    if request.is_model_facing() || !from_cli {
        return Err((NOT_A_TOOL.into(), RefusalClass::OutOfScope));
    }
    let field = |key: &str| {
        request
            .payload
            .get(key)
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                (
                    format!("a ticket redemption names its `{key}`"),
                    RefusalClass::InvalidRequest,
                )
            })
    };
    let (ticket, grant_id, method) = (field("ticket")?, field("grantId")?, field("method")?);
    let refused = |error: cairn_buckets::BucketError| (error.to_string(), RefusalClass::OutOfScope);
    let actor = BucketActor::from_request(orch, request)
        .await
        .map_err(refused)?;
    let service = orch.buckets().map_err(refused)?;
    let (url, content) = if let Some(number) = request.payload.get("partNumber") {
        let number = number
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(0);
        let checksum = request
            .payload
            .get("checksumSha256")
            .map(|value| value.as_str().unwrap_or_default().to_owned());
        let (url, next_ticket) = service
            .redeem_multipart_ticket(ticket, grant_id, method, &actor, number, checksum)
            .await
            .map_err(refused)?;
        let Some(url) = url else {
            return Ok(ObservedSafe::observe(
                DispatchOutput {
                    content: serde_json::json!({"method": method, "status": "retry", "nextTicket": next_ticket}).to_string(),
                    reminder_images: Vec::new(),
                    reminders: Vec::new(),
                    refusal: None,
                },
                Crossing::FinalResponse,
            ));
        };
        (
            url,
            serde_json::json!({"method": method, "url": GRANT_DELIVERY_SLOT, "nextTicket": next_ticket}),
        )
    } else {
        let url = service
            .redeem_presigned_ticket(ticket, grant_id, method, &actor)
            .map_err(refused)?;
        (
            url,
            serde_json::json!({"method": method, "url": GRANT_DELIVERY_SLOT}),
        )
    };
    ObservedSafe::observe_delivering(
        DispatchOutput {
            content: content.to_string(),
            reminder_images: Vec::new(),
            reminders: Vec::new(),
            refusal: None,
        },
        DeliveredGrant::new(url),
    )
    .map_err(|error| (error.to_string(), RefusalClass::OutOfScope))
}
