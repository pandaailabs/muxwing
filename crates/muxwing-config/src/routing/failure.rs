//! Compiled, bounded error routes. Provider-specific values remain configuration.
use super::{Predicate, matches, valid_key};
use crate::{Config, Snapshot};
use anyhow::{Result, ensure};
use muxwing_core::{
    domain::{DeploymentId, RoutePlan},
    providers::{HttpFailureKind, UpstreamErrorFacts},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ErrorRoute {
    pub id: String,
    pub when: ErrorCondition,
    pub action: ErrorAction,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ErrorCondition {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<BTreeMap<String, Predicate>>,
    pub status: Option<u16>,
    pub code: Option<String>,
    pub kind: Option<String>,
    pub provider_status: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ErrorAction {
    ReturnError,
    Fallback {
        select: BTreeMap<String, Predicate>,
        /// Explicit opt-in to route normally terminal HTTP request rejections.
        #[serde(default)]
        allow_request_errors: bool,
        /// Required so exhaustion never silently widens a designated route.
        on_exhausted: OnExhausted,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OnExhausted {
    ReturnError,
    UseDefault,
}

#[derive(Debug)]
pub enum CompiledErrorAction {
    ReturnError,
    Fallback {
        deployments: BTreeSet<DeploymentId>,
        allow_request_errors: bool,
        on_exhausted: OnExhausted,
    },
}

#[derive(Debug)]
pub struct CompiledErrorRoute {
    pub id: String,
    sources: BTreeSet<DeploymentId>,
    condition: ErrorCondition,
    pub action: CompiledErrorAction,
}

impl CompiledErrorRoute {
    pub fn allows_request_errors(&self) -> bool {
        matches!(
            self.action,
            CompiledErrorAction::Fallback {
                allow_request_errors: true,
                ..
            }
        )
    }
}

pub(super) fn select(
    config: &Config,
    model: &[DeploymentId],
    allowed: &BTreeSet<DeploymentId>,
    predicates: &BTreeMap<String, Predicate>,
) -> Result<BTreeSet<DeploymentId>> {
    ensure!(
        !predicates.is_empty() && predicates.len() <= 32,
        "selector requires 1..=32 predicates"
    );
    for (key, predicate) in predicates {
        ensure!(valid_key(key), "invalid selector key");
        predicate.validate()?;
    }
    let selected: BTreeSet<_> = model
        .iter()
        .filter(|id| matches(predicates, &config.deployments[*id].labels))
        .cloned()
        .collect();
    ensure!(
        !selected.is_empty(),
        "selector matches no deployments in this model"
    );
    ensure!(
        selected.is_subset(allowed),
        "selector escapes the route's allowed deployment set"
    );
    Ok(selected)
}

pub(super) fn compile(
    config: &Config,
    model: &[DeploymentId],
    allowed: &BTreeSet<DeploymentId>,
    rules: &[ErrorRoute],
) -> Result<Vec<Arc<CompiledErrorRoute>>> {
    ensure!(rules.len() <= 32, "at most 32 error routes are allowed");
    let mut ids = BTreeSet::new();
    rules
        .iter()
        .map(|rule| {
            ensure!(
                valid_key(&rule.id) && ids.insert(&rule.id),
                "invalid or duplicate error route ID"
            );
            let when = &rule.when;
            let machine = [&when.code, &when.kind, &when.provider_status];
            let has_machine = machine.iter().any(|v| v.is_some());
            ensure!(
                when.status.is_some() || has_machine,
                "error route requires an HTTP error condition"
            );
            ensure!(
                when.status.is_none_or(|s| (400..=599).contains(&s)),
                "error route status must be 400..599"
            );
            ensure!(
                machine
                    .into_iter()
                    .flatten()
                    .all(|v| !v.is_empty() && v.len() <= 256 && !v.chars().any(char::is_control)),
                "error route machine fields must contain 1..256 non-control bytes"
            );
            let sources = match &when.source {
                Some(predicates) => select(
                    config,
                    &allowed.iter().cloned().collect::<Vec<_>>(),
                    allowed,
                    predicates,
                )?,
                None => allowed.clone(),
            };
            let action = match &rule.action {
                ErrorAction::ReturnError => CompiledErrorAction::ReturnError,
                ErrorAction::Fallback {
                    select: predicates,
                    on_exhausted,
                    allow_request_errors,
                } => {
                    ensure!(
                        !allow_request_errors || (when.source.is_some() && when.status.is_some()),
                        "allow_request_errors requires explicit source and HTTP status"
                    );
                    ensure!(
                        *allow_request_errors
                            || has_machine
                            || when
                                .status
                                .is_some_and(|s| HttpFailureKind::classify(s, None)
                                    != HttpFailureKind::Request),
                        "request-error fallback requires a machine-readable condition"
                    );
                    CompiledErrorAction::Fallback {
                        deployments: select(config, model, allowed, predicates)?,
                        allow_request_errors: *allow_request_errors,
                        on_exhausted: *on_exhausted,
                    }
                }
            };
            Ok(Arc::new(CompiledErrorRoute {
                id: rule.id.clone(),
                sources,
                condition: when.clone(),
                action,
            }))
        })
        .collect()
}

impl Snapshot {
    /// Only a route selected from the pinned snapshot can supply error actions.
    pub fn error_route(
        &self,
        plan: Option<&RoutePlan>,
        source: &DeploymentId,
        status: u16,
        facts: &UpstreamErrorFacts,
    ) -> Option<Arc<CompiledErrorRoute>> {
        let plan = plan?;
        let routes = self.routes.get(&plan.model)?;
        let rules = match plan.rule_id.as_ref() {
            Some(id) => routes.failures.get(id)?,
            None => &routes.default_failures,
        };
        rules
            .iter()
            .find(|rule| {
                let when = &rule.condition;
                rule.sources.contains(source)
                    && when.status.is_none_or(|expected| status == expected)
                    && when
                        .code
                        .as_ref()
                        .is_none_or(|expected| facts.code.as_ref() == Some(expected))
                    && when
                        .kind
                        .as_ref()
                        .is_none_or(|expected| facts.kind.as_ref() == Some(expected))
                    && when
                        .provider_status
                        .as_ref()
                        .is_none_or(|expected| facts.status.as_ref() == Some(expected))
            })
            .cloned()
    }
}
