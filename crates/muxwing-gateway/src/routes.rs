//! Immutable method/path dispatch, built and validated at application startup.
use crate::context::RequestContext;
use async_trait::async_trait;
use http::Method;
use matchit::{Params, Router};
use muxwing_config::{Caller, Snapshot};
use pingora::{Error, ErrorType, Result, prelude::Session};
use std::{
    collections::{BTreeMap, HashMap, hash_map::Entry},
    sync::Arc,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    Public,
    ApiKey,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Availability {
    /// Health and diagnostics remain accessible during graceful shutdown.
    Always,
    /// Accept requests until draining starts, including the discovery withdrawal window.
    Ready,
}

#[derive(Clone, Copy, Debug)]
pub struct RoutePolicy {
    pub access: Access,
    pub availability: Availability,
}

pub struct HandlerContext<'a> {
    pub snapshot: &'a Arc<Snapshot>,
    pub params: &'a Params<'a, 'a>,
    pub(crate) caller: Option<&'a Caller>,
}

impl HandlerContext<'_> {
    /// A protected handler cannot accidentally execute without an identity.
    pub fn caller(&self) -> Result<&Caller> {
        self.caller.ok_or_else(|| {
            Error::explain(
                ErrorType::InternalError,
                "authenticated handler registered without API key policy",
            )
        })
    }
}

#[async_trait]
pub trait RouteHandler: Send + Sync {
    async fn handle(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        request: HandlerContext<'_>,
    ) -> Result<()>;
}

pub struct Route {
    pub policy: RoutePolicy,
    pub handler: Box<dyn RouteHandler>,
}

#[derive(Debug, thiserror::Error)]
pub enum RegistrationError {
    #[error("duplicate route: {method} {path}")]
    Duplicate { method: Method, path: String },
    #[error("invalid or conflicting route {path}: {source}")]
    Path {
        path: String,
        source: matchit::InsertError,
    },
}

#[derive(Default)]
pub struct RouteBuilder {
    registrations: Vec<(Method, String, Route)>,
}

impl RouteBuilder {
    pub fn register(
        &mut self,
        method: Method,
        path: impl Into<String>,
        policy: RoutePolicy,
        handler: impl RouteHandler + 'static,
    ) -> &mut Self {
        self.registrations.push((
            method,
            path.into(),
            Route {
                policy,
                handler: Box::new(handler),
            },
        ));
        self
    }

    /// Reject conflicting registrations before the server accepts any traffic.
    pub fn build(self) -> std::result::Result<RouteRegistry, RegistrationError> {
        let mut paths: BTreeMap<String, HashMap<Method, Route>> = BTreeMap::new();
        for (method, path, route) in self.registrations {
            match paths.entry(path.clone()).or_default().entry(method.clone()) {
                Entry::Vacant(entry) => {
                    entry.insert(route);
                }
                Entry::Occupied(_) => return Err(RegistrationError::Duplicate { method, path }),
            }
        }
        let mut router = Router::new();
        for (path, methods) in paths {
            let mut allowed: Vec<_> = methods.keys().map(Method::as_str).collect();
            allowed.sort_unstable();
            let allow = allowed.join(", ");
            router
                .insert(
                    path.clone(),
                    MethodRoutes {
                        methods,
                        allow,
                        template: path.clone(),
                    },
                )
                .map_err(|source| RegistrationError::Path { path, source })?;
        }
        Ok(RouteRegistry { router })
    }
}

struct MethodRoutes {
    template: String,
    methods: HashMap<Method, Route>,
    allow: String,
}

pub struct RouteRegistry {
    router: Router<MethodRoutes>,
}

pub enum RouteMatch<'routes, 'path> {
    Found {
        template: &'routes str,
        route: &'routes Route,
        params: Params<'routes, 'path>,
    },
    MethodNotAllowed {
        template: &'routes str,
        allow: &'routes str,
    },
    NotFound,
}

impl RouteRegistry {
    pub fn resolve<'r, 'p>(&'r self, method: &Method, path: &'p str) -> RouteMatch<'r, 'p> {
        let Ok(matched) = self.router.at(path) else {
            return RouteMatch::NotFound;
        };
        match matched.value.methods.get(method) {
            Some(route) => RouteMatch::Found {
                template: &matched.value.template,
                route,
                params: matched.params,
            },
            None => RouteMatch::MethodNotAllowed {
                template: &matched.value.template,
                allow: &matched.value.allow,
            },
        }
    }
}
