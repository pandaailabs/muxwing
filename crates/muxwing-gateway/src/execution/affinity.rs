//! Apply provider-owned state constraints before account selection.
use super::ExecutionError;
use muxwing_config::Snapshot;
use muxwing_core::{
    domain::DeploymentId,
    providers::{Operation, RequestAffinity},
};
use std::collections::BTreeSet;

pub(super) fn binding(
    snapshot: &Snapshot,
    id: &DeploymentId,
    operation: Operation,
) -> Result<String, ExecutionError> {
    snapshot.config.target_binding(id, operation).map_err(|_| {
        ExecutionError::new(
            500,
            "invalid_target_identity",
            "Cannot identify upstream target",
        )
    })
}

pub(super) fn exclude_unbound(
    snapshot: &Snapshot,
    model: &str,
    operation: Operation,
    affinity: &RequestAffinity,
    excluded: &mut BTreeSet<DeploymentId>,
) -> Result<(), ExecutionError> {
    let mut matched = false;
    let mut targets = BTreeSet::new();
    for id in &snapshot.config.models[model].deployments {
        let account = &snapshot.config.accounts[&snapshot.config.deployments[id].account];
        let mismatched_binding = match &affinity.binding {
            Some(expected) => binding(snapshot, id, operation)? != *expected,
            None => false,
        };
        if snapshot.config.providers[&account.provider].kind != affinity.provider
            || mismatched_binding
        {
            excluded.insert(id.clone());
        } else {
            matched = true;
            if affinity.require_unique_target {
                targets.insert(binding(snapshot, id, operation)?);
            }
        }
    }
    if affinity.require_unique_target && targets.len() != 1 {
        return Err(ExecutionError::new(
            400,
            "ambiguous_legacy_session",
            "Legacy application sessions require a model with exactly one configured upstream target",
        ));
    }
    if affinity.binding.is_some() && !matched {
        return Err(ExecutionError::new(
            400,
            "invalid_continuation",
            "Continuation does not match an available model target",
        ));
    }
    Ok(())
}
