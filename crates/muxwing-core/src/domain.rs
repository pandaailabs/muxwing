use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, fmt, sync::Arc};

macro_rules! identifier {
    ($name:ident) => {
        #[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
        #[serde(transparent)]
        pub struct $name(pub String);
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }
    };
}
identifier!(ProviderId);
identifier!(AccountId);
identifier!(DeploymentId);
identifier!(CallerId);

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum Capability {
    Chat,
    Responses,
    Decisions,
    Embeddings,
    Images,
    ImageEdits,
    Videos,
    Transcription,
    Speech,
    Realtime,
    Tools,
    Vision,
    StructuredOutput,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum ProviderKind {
    OpenAi,
    OpenRouter,
    Xai,
    Byteplus,
    Google,
    Dashscope,
    DashscopeApplication,
    DashscopeImages,
    VolcanoVision,
    ElevenLabs,
}

#[derive(Clone, Debug)]
pub struct RouteRequirements {
    pub model: String,
    pub capabilities: BTreeSet<Capability>,
    /// Bound upstream state (e.g. a provider response ID) prevents arbitrary fallback.
    pub affinity: Option<DeploymentId>,
    /// Server-compiled constraints, shared by every attempt and batch child.
    pub route_plan: Option<Arc<RoutePlan>>,
}

#[derive(Clone, Debug)]
pub struct RoutePlan {
    pub revision: String,
    pub model: String,
    pub rule_id: Option<String>,
    pub deployments: BTreeSet<DeploymentId>,
    /// Optional ordinary candidate subset; error routes may select other members
    /// of deployments, but never widen that hard boundary.
    pub normal_deployments: Option<BTreeSet<DeploymentId>>,
}
