//! Where each `ResourceSpans` is stored, and the mapping of a whole export
//! request into spans to store and spans rejected.

use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{KeyValue, any_value};
use tracelake_core::Span;

use super::OtlpSettings;
use super::mapping::{Rejection, ResourceContext, map_span};

/// Most rejected spans listed one by one in `partial_success.error_message`.
pub const MAX_LISTED_REJECTIONS: usize = 20;

const NO_TENANT: &str = "no tenant: the resource has neither tracelake.tenant nor \
service.namespace, and TRACELAKE_OTLP_TENANT is not set";
const NO_NAMESPACE: &str = "no namespace: the resource has neither tracelake.namespace nor \
service.name, and TRACELAKE_OTLP_NAMESPACE is not set";

/// The spans of one export request, mapped.
#[derive(Debug, Default)]
pub struct MappedBatch {
    /// Valid spans, in arrival order.
    pub spans: Vec<Span>,
    pub rejected: Vec<Rejection>,
    /// Spans in the request.
    pub received: usize,
}

/// The last non-empty string value of a resource attribute.
fn resource_string<'a>(attributes: &'a [KeyValue], key: &str) -> Option<&'a str> {
    attributes
        .iter()
        .rev()
        .filter(|pair| pair.key == key)
        .find_map(|pair| match pair.value.as_ref()?.value.as_ref()? {
            any_value::Value::StringValue(text) if !text.is_empty() => Some(text.as_str()),
            _ => None,
        })
}

/// The tenant of a resource. A tenant token's own tenant takes precedence
/// over everything the resource says, `tracelake.tenant` included, so a
/// tenant token never writes to another tenant. Without one:
/// `tracelake.tenant`, then `service.namespace`, then the default.
pub fn resolve_tenant(
    attributes: &[KeyValue],
    caller: Option<&str>,
    default: Option<&str>,
) -> Option<String> {
    if let Some(caller) = caller {
        return Some(caller.to_string());
    }
    resource_string(attributes, "tracelake.tenant")
        .or_else(|| resource_string(attributes, "service.namespace"))
        .or(default)
        .map(str::to_string)
}

/// The namespace of a resource: `tracelake.namespace`, then
/// `service.name`, then the default.
pub fn resolve_namespace(attributes: &[KeyValue], default: Option<&str>) -> Option<String> {
    resource_string(attributes, "tracelake.namespace")
        .or_else(|| resource_string(attributes, "service.name"))
        .or(default)
        .map(str::to_string)
}

/// Maps every span of a request, after the spans its decoding already
/// `rejected`. With a tenant token (`caller`), every span goes to the
/// token's tenant whatever its resource names.
pub fn map_request(
    request: &ExportTraceServiceRequest,
    rejected: Vec<Rejection>,
    caller: Option<&str>,
    settings: &OtlpSettings,
) -> MappedBatch {
    let mut batch = MappedBatch {
        received: rejected.len(),
        rejected,
        ..MappedBatch::default()
    };
    for resource_spans in &request.resource_spans {
        let attributes = resource_spans
            .resource
            .as_ref()
            .map_or(&[][..], |resource| &resource.attributes[..]);
        let tenant = resolve_tenant(attributes, caller, settings.default_tenant.as_deref());
        let namespace = resolve_namespace(attributes, settings.default_namespace.as_deref());
        let context = match (tenant, namespace) {
            (Some(tenant), Some(namespace)) => {
                Ok(ResourceContext::new(tenant, namespace, attributes))
            }
            (None, _) => Err(NO_TENANT),
            (Some(_), None) => Err(NO_NAMESPACE),
        };
        for scope_spans in &resource_spans.scope_spans {
            for span in &scope_spans.spans {
                batch.received += 1;
                let mapped = match &context {
                    Ok(context) => map_span(context, scope_spans.scope.as_ref(), span),
                    Err(reason) => Err(Rejection::of(span, *reason)),
                };
                match mapped {
                    Ok(span) => batch.spans.push(span),
                    Err(rejection) => batch.rejected.push(rejection),
                }
            }
        }
    }
    batch
}

/// `partial_success.error_message`: how many spans were rejected, then each
/// as `<trace id>/<span id>: <reason>`, at most [`MAX_LISTED_REJECTIONS`].
pub fn rejection_message(rejected: &[Rejection], received: usize) -> String {
    let listed: Vec<String> = rejected
        .iter()
        .take(MAX_LISTED_REJECTIONS)
        .map(|rejection| {
            format!(
                "{}/{}: {}",
                rejection.trace_id, rejection.span_id, rejection.reason
            )
        })
        .collect();
    let mut message = format!(
        "{} of {received} spans rejected: {}",
        rejected.len(),
        listed.join("; ")
    );
    if rejected.len() > MAX_LISTED_REJECTIONS {
        message.push_str(&format!(
            "; and {} more",
            rejected.len() - MAX_LISTED_REJECTIONS
        ));
    }
    message
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::common::v1::AnyValue;
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span as OtlpSpan};

    fn kv(key: &str, value: &str) -> KeyValue {
        KeyValue {
            key: key.to_string(),
            value: Some(AnyValue {
                value: Some(any_value::Value::StringValue(value.to_string())),
            }),
            key_strindex: 0,
        }
    }

    fn settings(tenant: Option<&str>, namespace: Option<&str>) -> OtlpSettings {
        OtlpSettings {
            default_tenant: tenant.map(str::to_string),
            default_namespace: namespace.map(str::to_string),
            ..OtlpSettings::default()
        }
    }

    #[test]
    fn the_tenant_comes_from_tracelake_tenant_then_service_namespace_then_the_default() {
        let both = [
            kv("service.namespace", "svc-ns"),
            kv("tracelake.tenant", "acme"),
        ];
        assert_eq!(
            resolve_tenant(&both, None, Some("env")),
            Some("acme".into())
        );
        let service = [
            kv("service.namespace", "svc-ns"),
            kv("tracelake.tenant", ""),
        ];
        assert_eq!(
            resolve_tenant(&service, None, Some("env")),
            Some("svc-ns".into())
        );
        assert_eq!(resolve_tenant(&[], None, Some("env")), Some("env".into()));
        assert_eq!(resolve_tenant(&[], None, None), None);
    }

    #[test]
    fn the_namespace_comes_from_tracelake_namespace_then_service_name_then_the_default() {
        let both = [kv("service.name", "bot"), kv("tracelake.namespace", "prod")];
        assert_eq!(resolve_namespace(&both, Some("env")), Some("prod".into()));
        assert_eq!(
            resolve_namespace(&both[..1], Some("env")),
            Some("bot".into())
        );
        assert_eq!(resolve_namespace(&[], Some("env")), Some("env".into()));
        assert_eq!(resolve_namespace(&[], None), None);
    }

    #[test]
    fn a_tenant_token_takes_precedence_over_everything_the_resource_names() {
        let fallbacks = [kv("service.namespace", "svc-ns")];
        assert_eq!(
            resolve_tenant(&fallbacks, Some("acme"), Some("env")),
            Some("acme".into())
        );
        let same = [kv("tracelake.tenant", "acme")];
        assert_eq!(
            resolve_tenant(&same, Some("acme"), None),
            Some("acme".into())
        );
        let other = [
            kv("tracelake.tenant", "globex"),
            kv("service.namespace", "initech"),
        ];
        assert_eq!(
            resolve_tenant(&other, Some("acme"), Some("env")),
            Some("acme".into())
        );
        assert_eq!(resolve_tenant(&[], Some("acme"), None), Some("acme".into()));
    }

    fn span(id: u8) -> OtlpSpan {
        OtlpSpan {
            trace_id: vec![1; 16],
            span_id: vec![id; 8],
            name: "s".to_string(),
            start_time_unix_nano: 1_000,
            end_time_unix_nano: 2_000,
            ..OtlpSpan::default()
        }
    }

    fn resource_spans(attributes: Vec<KeyValue>, spans: Vec<OtlpSpan>) -> ResourceSpans {
        ResourceSpans {
            resource: Some(Resource {
                attributes,
                ..Resource::default()
            }),
            scope_spans: vec![ScopeSpans {
                spans,
                ..ScopeSpans::default()
            }],
            schema_url: String::new(),
        }
    }

    #[test]
    fn spans_of_a_resource_without_a_tenant_or_namespace_are_rejected() {
        let request = ExportTraceServiceRequest {
            resource_spans: vec![
                resource_spans(vec![kv("service.name", "bot")], vec![span(1), span(2)]),
                resource_spans(vec![kv("tracelake.tenant", "acme")], vec![span(3)]),
                resource_spans(
                    vec![kv("tracelake.tenant", "acme"), kv("service.name", "bot")],
                    vec![span(4), span(0)],
                ),
            ],
        };
        let batch = map_request(&request, Vec::new(), None, &settings(None, None));

        assert_eq!(batch.received, 5);
        assert_eq!(batch.spans.len(), 1);
        assert_eq!(batch.spans[0].tenant_id, "acme");
        assert_eq!(batch.spans[0].namespace, "bot");
        let reasons: Vec<&str> = batch.rejected.iter().map(|r| r.reason.as_str()).collect();
        assert_eq!(
            reasons,
            vec![NO_TENANT, NO_TENANT, NO_NAMESPACE, "span_id is all zero"]
        );

        let defaults = map_request(&request, Vec::new(), None, &settings(Some("t"), Some("n")));
        assert_eq!(defaults.spans.len(), 4);
    }

    #[test]
    fn with_a_tenant_token_every_span_goes_to_the_tokens_tenant() {
        let request = ExportTraceServiceRequest {
            resource_spans: vec![
                resource_spans(vec![kv("service.name", "bot")], vec![span(1)]),
                resource_spans(
                    vec![kv("tracelake.tenant", "globex"), kv("service.name", "bot")],
                    vec![span(2)],
                ),
                resource_spans(
                    vec![
                        kv("service.namespace", "initech"),
                        kv("service.name", "bot"),
                    ],
                    vec![span(3)],
                ),
            ],
        };
        let batch = map_request(
            &request,
            Vec::new(),
            Some("acme"),
            &settings(Some("env-tenant"), None),
        );
        assert!(batch.rejected.is_empty());
        assert_eq!(batch.spans.len(), 3);
        assert!(batch.spans.iter().all(|span| span.tenant_id == "acme"));
    }

    fn rejections(count: usize) -> Vec<Rejection> {
        (0..count)
            .map(|index| Rejection {
                trace_id: "t".to_string(),
                span_id: format!("s{index}"),
                reason: "bad".to_string(),
            })
            .collect()
    }

    #[test]
    fn the_rejection_message_counts_and_lists_each_span() {
        assert_eq!(
            rejection_message(&rejections(2), 100),
            "2 of 100 spans rejected: t/s0: bad; t/s1: bad"
        );
    }

    #[test]
    fn the_rejection_message_lists_at_most_twenty() {
        let message = rejection_message(&rejections(23), 30);
        assert!(message.starts_with("23 of 30 spans rejected: t/s0: bad; "));
        assert!(message.contains("t/s19: bad; and 3 more"));
        assert!(!message.contains("t/s20"));
    }
}
