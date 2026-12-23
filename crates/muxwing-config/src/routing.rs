//! Configuration-owned request routes share the model's retry and time budgets.
use crate::{Config, Snapshot};
use anyhow::{Context, Result, ensure};
use muxwing_core::{domain::RoutePlan, providers::OpenAiRequest};
use serde::{Deserialize, Serialize, de};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

const MAX_LABELS: usize = 32;
const MAX_RULES: usize = 64;
const MAX_VALUES: usize = 256;
const MAX_ROUTING_BYTES: usize = 8192;

mod failure;
pub use failure::{CompiledErrorAction, CompiledErrorRoute, ErrorRoute, OnExhausted};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RoutingConfig {
    #[serde(default)]
    pub labels: BTreeMap<String, LabelDefinition>,
}
impl RoutingConfig {
    pub fn is_empty(&self) -> bool {
        self.labels.is_empty()
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LabelDefinition {
    pub values: BTreeSet<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ModelRouting {
    pub rules: Vec<RoutingRule>,
    /// Required explicitly: a valid request must never silently lose constraints.
    pub unmatched: Unmatched,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Unmatched {
    Reject,
    Default,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RoutingRule {
    pub id: String,
    pub when: BTreeMap<String, Predicate>,
    /// These predicates inspect deployment labels, not caller identity or model names.
    pub select: BTreeMap<String, Predicate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub normal_select: Option<BTreeMap<String, Predicate>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub on_error: Vec<ErrorRoute>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum Predicate {
    Eq { eq: String },
    In { r#in: BTreeSet<String> },
    Exists { exists: bool },
}
impl Predicate {
    fn matches(&self, value: Option<&String>) -> bool {
        match self {
            Self::Eq { eq } => value == Some(eq),
            Self::In { r#in } => value.is_some_and(|value| r#in.contains(value)),
            Self::Exists { exists } => value.is_some() == *exists,
        }
    }
    fn values(&self) -> Box<dyn Iterator<Item = &String> + '_> {
        match self {
            Self::Eq { eq } => Box::new(std::iter::once(eq)),
            Self::In { r#in } => Box::new(r#in.iter()),
            Self::Exists { .. } => Box::new(std::iter::empty()),
        }
    }
    fn validate(&self) -> Result<()> {
        if let Self::In { r#in } = self {
            ensure!(
                !r#in.is_empty() && r#in.len() <= MAX_VALUES,
                "in requires 1..=256 values"
            );
        }
        ensure!(
            self.values().all(|v| valid_value(v)),
            "invalid routing predicate value"
        );
        Ok(())
    }
}

pub(crate) struct CompiledRoutes {
    rules: Vec<(BTreeMap<String, Predicate>, Arc<RoutePlan>)>,
    default: Option<Arc<RoutePlan>>,
    ordinary: Option<Arc<RoutePlan>>,
    default_failures: Vec<Arc<CompiledErrorRoute>>,
    failures: BTreeMap<String, Vec<Arc<CompiledErrorRoute>>>,
}

fn valid_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= 64
        && key
            .bytes()
            .all(|v| v.is_ascii_alphanumeric() || b"_.-".contains(&v))
}
fn valid_value(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value.trim() == value
        && !value.chars().any(char::is_control)
}
fn matches(predicates: &BTreeMap<String, Predicate>, labels: &BTreeMap<String, String>) -> bool {
    predicates
        .iter()
        .all(|(key, predicate)| predicate.matches(labels.get(key)))
}

pub(crate) fn compile(config: &Config) -> Result<BTreeMap<String, CompiledRoutes>> {
    ensure!(
        config.routing.labels.len() <= MAX_LABELS,
        "at most 32 routing label definitions are allowed"
    );
    for (key, definition) in &config.routing.labels {
        ensure!(valid_key(key), "invalid routing label key {key}");
        ensure!(
            !definition.values.is_empty()
                && definition.values.len() <= MAX_VALUES
                && definition.values.iter().all(|value| valid_value(value)),
            "label {key}: requires 1..=256 valid values"
        );
    }
    for (id, deployment) in &config.deployments {
        ensure!(
            deployment.labels.len() <= MAX_LABELS
                && deployment
                    .labels
                    .iter()
                    .all(|(k, v)| valid_key(k) && valid_value(v)),
            "deployment {id}: invalid labels"
        );
    }
    config
        .models
        .iter()
        .filter(|(_, group)| group.routing.is_some() || !group.on_error.is_empty())
        .map(|(model, group)| {
            let routing = group.routing.as_ref();
            if let Some(routing) = routing {
                ensure!(
                    !routing.rules.is_empty() && routing.rules.len() <= MAX_RULES,
                    "model {model}: routing requires 1..=64 rules"
                );
            }
            let allowed = group.deployments.iter().cloned().collect();
            let default_failures =
                failure::compile(config, &group.deployments, &allowed, &group.on_error)
                    .with_context(|| format!("model {model} on_error"))?;
            let ordinary = (!group.on_error.is_empty()).then(|| {
                Arc::new(RoutePlan {
                    revision: config.revision.clone(),
                    model: model.clone(),
                    rule_id: None,
                    deployments: group.deployments.iter().cloned().collect(),
                    normal_deployments: None,
                })
            });
            let mut ids = BTreeSet::new();
            let mut rules = Vec::new();
            let mut failures = BTreeMap::new();
            for rule in routing.into_iter().flat_map(|routing| &routing.rules) {
                ensure!(
                    valid_key(&rule.id) && ids.insert(&rule.id),
                    "model {model}: invalid or duplicate rule ID"
                );
                validate_rule(rule, &config.routing)
                    .with_context(|| format!("model {model} rule {}", rule.id))?;
                let deployments: BTreeSet<_> = group
                    .deployments
                    .iter()
                    .filter(|id| matches(&rule.select, &config.deployments[*id].labels))
                    .cloned()
                    .collect();
                ensure!(
                    !deployments.is_empty(),
                    "model {model} rule {}: selector matches no deployments in this model",
                    rule.id
                );
                let normal_deployments = rule
                    .normal_select
                    .as_ref()
                    .map(|select| failure::select(config, &group.deployments, &deployments, select))
                    .transpose()
                    .with_context(|| format!("model {model} rule {} normal_select", rule.id))?;
                failures.insert(
                    rule.id.clone(),
                    failure::compile(config, &group.deployments, &deployments, &rule.on_error)
                        .with_context(|| format!("model {model} rule {} on_error", rule.id))?,
                );
                rules.push((
                    rule.when.clone(),
                    Arc::new(RoutePlan {
                        revision: config.revision.clone(),
                        model: model.clone(),
                        rule_id: Some(rule.id.clone()),
                        deployments,
                        normal_deployments,
                    }),
                ));
            }
            let default = routing
                .is_some_and(|routing| matches!(routing.unmatched, Unmatched::Default))
                .then(|| {
                    Arc::new(RoutePlan {
                        revision: config.revision.clone(),
                        model: model.clone(),
                        rule_id: None,
                        deployments: group.deployments.iter().cloned().collect(),
                        normal_deployments: None,
                    })
                });
            Ok((
                model.clone(),
                CompiledRoutes {
                    rules,
                    default,
                    ordinary,
                    default_failures,
                    failures,
                },
            ))
        })
        .collect()
}

fn validate_rule(rule: &RoutingRule, routing: &RoutingConfig) -> Result<()> {
    ensure!(
        !rule.when.is_empty() && rule.when.len() <= MAX_LABELS,
        "when requires 1..=32 conditions"
    );
    ensure!(
        !rule.select.is_empty() && rule.select.len() <= MAX_LABELS,
        "select requires 1..=32 conditions"
    );
    for (key, predicate) in &rule.when {
        let definition = routing
            .labels
            .get(key)
            .context("condition references an undefined request label")?;
        predicate.validate()?;
        ensure!(
            predicate
                .values()
                .all(|value| definition.values.contains(value)),
            "condition references an undefined label value"
        );
    }
    for (key, predicate) in &rule.select {
        ensure!(valid_key(key), "invalid deployment selector key");
        predicate.validate()?;
    }
    Ok(())
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum RoutePlanError {
    #[error("Expected muxwing.routing.labels with 1..=32 unique string labels, at most 8192 bytes")]
    InvalidLabels,
    #[error("Unknown routing label key or value")]
    UnknownLabel,
    #[error("Request labels are not configured for this logical model")]
    UnsupportedModel,
    #[error("No routing rule matches these request labels")]
    NoMatchingRule,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestRouting {
    #[serde(deserialize_with = "unique_labels")]
    labels: BTreeMap<String, String>,
}

fn unique_labels<'de, D: de::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<BTreeMap<String, String>, D::Error> {
    struct Labels;
    impl<'de> de::Visitor<'de> for Labels {
        type Value = BTreeMap<String, String>;
        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a bounded map of unique string labels")
        }
        fn visit_map<M: de::MapAccess<'de>>(
            self,
            mut map: M,
        ) -> std::result::Result<Self::Value, M::Error> {
            let mut values = BTreeMap::new();
            while let Some((key, value)) = map.next_entry::<String, String>()? {
                if values.len() >= MAX_LABELS
                    || !valid_key(&key)
                    || !valid_value(&value)
                    || values.insert(key, value).is_some()
                {
                    return Err(de::Error::custom("invalid or duplicate routing label"));
                }
            }
            if values.is_empty() {
                return Err(de::Error::custom("routing labels cannot be empty"));
            }
            Ok(values)
        }
    }
    deserializer.deserialize_map(Labels)
}

impl Snapshot {
    /// Compile once before planning; clones and retries retain the same allowed pool.
    pub fn apply_route(
        &self,
        request: &mut OpenAiRequest,
    ) -> std::result::Result<(), RoutePlanError> {
        let Some(raw) = request.muxwing.routing.take() else {
            if request.route_plan.is_none() {
                request.route_plan = self
                    .routes
                    .get(&request.model)
                    .and_then(|routes| routes.ordinary.clone());
            }
            return Ok(());
        };
        if raw.get().len() > MAX_ROUTING_BYTES {
            return Err(RoutePlanError::InvalidLabels);
        }
        let routing: RequestRouting =
            serde_json::from_str(raw.get()).map_err(|_| RoutePlanError::InvalidLabels)?;
        for (key, value) in &routing.labels {
            if !self
                .config
                .routing
                .labels
                .get(key)
                .is_some_and(|definition| definition.values.contains(value))
            {
                return Err(RoutePlanError::UnknownLabel);
            }
        }
        if self
            .config
            .models
            .get(&request.model)
            .is_none_or(|group| group.routing.is_none())
        {
            return Err(RoutePlanError::UnsupportedModel);
        }
        let compiled = self
            .routes
            .get(&request.model)
            .ok_or(RoutePlanError::UnsupportedModel)?;
        request.route_plan = Some(
            compiled
                .rules
                .iter()
                .find(|(predicates, _)| matches(predicates, &routing.labels))
                .map(|(_, plan)| plan)
                .or(compiled.default.as_ref())
                .ok_or(RoutePlanError::NoMatchingRule)?
                .clone(),
        );
        Ok(())
    }
}
