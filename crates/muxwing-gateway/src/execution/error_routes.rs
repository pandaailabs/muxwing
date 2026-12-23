//! Per-attempt-chain candidate state; no counter, deadline or health reset.
use muxwing_config::routing::{CompiledErrorAction, CompiledErrorRoute, OnExhausted};
use muxwing_core::domain::{DeploymentId, RoutePlan};
use std::{borrow::Cow, collections::BTreeSet, sync::Arc};

pub(super) struct ErrorRoutes<'a> {
    normal: Option<&'a BTreeSet<DeploymentId>>,
    active: Option<Arc<CompiledErrorRoute>>,
}

impl<'a> ErrorRoutes<'a> {
    pub fn new(plan: Option<&'a RoutePlan>) -> Self {
        Self {
            normal: plan.and_then(|plan| plan.normal_deployments.as_ref()),
            active: None,
        }
    }

    pub fn enter(&mut self, rule: &Arc<CompiledErrorRoute>) {
        self.active = Some(rule.clone());
    }

    pub fn excluded<'b>(
        &self,
        excluded: &'b BTreeSet<DeploymentId>,
        deployments: &[DeploymentId],
    ) -> Cow<'b, BTreeSet<DeploymentId>> {
        let allowed = match self.active.as_ref().map(|rule| &rule.action) {
            Some(CompiledErrorAction::Fallback { deployments, .. }) => Some(deployments),
            _ => self.normal,
        };
        match allowed {
            None => Cow::Borrowed(excluded),
            Some(allowed) => {
                let mut selected = excluded.clone();
                selected.extend(
                    deployments
                        .iter()
                        .filter(|id| !allowed.contains(id))
                        .cloned(),
                );
                Cow::Owned(selected)
            }
        }
    }

    pub fn resume_default(&mut self) -> Option<Arc<CompiledErrorRoute>> {
        if matches!(
            self.active.as_ref().map(|rule| &rule.action),
            Some(CompiledErrorAction::Fallback {
                on_exhausted: OnExhausted::UseDefault,
                ..
            })
        ) {
            self.active.take()
        } else {
            None
        }
    }
}
