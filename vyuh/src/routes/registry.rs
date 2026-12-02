//! Immutable route reversal and resolution for a built site.

use std::collections::{BTreeMap, HashMap};

use axum::http::{Method, Uri};
use matchit::Router;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};

use crate::{Operation, OperationId, OperationKind};

#[derive(Clone)]
struct RouteEntry {
    path: String,
    signed: Option<OperationId>,
}

#[derive(Clone, Copy)]
struct RouteTarget {
    id: OperationId,
    trim: bool,
}

/// Immutable indexes used to reverse and resolve registered routes.
pub(crate) struct RouteRegistry {
    pub(crate) public_origin: Option<Uri>,
    keys: Option<Box<[ring::hmac::Key]>>,
    names: BTreeMap<String, RouteEntry>,
    methods: HashMap<Method, Router<RouteTarget>>,
}

impl RouteRegistry {
    /// Builds route indexes from finalized operation metadata.
    pub(crate) fn build<'a>(
        operations: impl Iterator<Item = &'a Operation>,
    ) -> Result<Self, String> {
        let mut registry = Self {
            public_origin: None,
            keys: None,
            names: BTreeMap::new(),
            methods: HashMap::new(),
        };
        for operation in operations.filter(|value| value.kind == OperationKind::Route) {
            registry.insert(operation)?;
        }
        Ok(registry)
    }

    fn insert(&mut self, operation: &Operation) -> Result<(), String> {
        let signed = super::signed_uri::guarded(operation)?;
        if signed {
            super::signed_uri::validate_template(&operation.path)
                .map_err(|e| format!("signed route '{}': {e}", operation.name))?;
        }
        self.names.insert(
            operation.name.clone(),
            RouteEntry {
                path: operation.path.clone(),
                signed: signed.then_some(operation.id),
            },
        );
        for (method_name, _) in operation.methods.iter() {
            let method = Method::from_bytes(method_name.as_bytes())
                .map_err(|_| format!("invalid route method {method_name}"))?;
            let path = crate::slash::internal_path(&operation.path);
            self.insert_path(
                &method,
                path,
                RouteTarget {
                    id: operation.id,
                    trim: operation.trim,
                },
            )?;
        }
        Ok(())
    }

    /// Freeze purpose-separated rotation keys only for sites that declare a signed route.
    pub(crate) fn configure_signing(
        &mut self,
        conf: &crate::SiteConf,
        ring: &crate::auth::SecretRing,
    ) -> Result<(), crate::conf::ConfError> {
        if self.names.values().any(|entry| entry.signed.is_some()) {
            self.keys = super::signed_uri::keys(conf, ring, self.public_origin.as_ref())?;
        }
        Ok(())
    }

    fn insert_path(
        &mut self,
        method: &Method,
        path: &str,
        target: RouteTarget,
    ) -> Result<(), String> {
        self.methods
            .entry(method.clone())
            .or_default()
            .insert(path, target)
            .map(|_| ())
            .map_err(|error| format!("conflicting route {method} {path}: {error}"))
    }

    fn reverse_url(&self, name: &str, args: &[(&str, &str)]) -> Option<String> {
        let entry = self.names.get(name)?;
        let mut path = entry.path.clone();
        for (name, value) in args {
            let placeholder = format!("{{{name}}}");
            if path.contains(&placeholder) {
                let encoded = utf8_percent_encode(value, NON_ALPHANUMERIC).to_string();
                path = path.replace(&placeholder, &encoded);
            }
        }
        (!path.contains('{') && !path.contains('}')).then_some(path)
    }

    fn resolve_url(&self, method: &Method, url: &str) -> Option<OperationId> {
        let without_fragment = url.split('#').next()?;
        let uri = without_fragment.parse::<Uri>().ok()?;
        let path = crate::slash::internal_path(uri.path());
        let matched = self.methods.get(method)?.at(path).ok()?.value;
        if uri.path() != "/" && uri.path().ends_with('/') && !matched.trim {
            None
        } else {
            Some(matched.id)
        }
    }
}

/// Read-only route reversal and resolution for one built site.
pub struct Routes<'a> {
    registry: &'a RouteRegistry,
}

impl<'a> Routes<'a> {
    pub(crate) const fn new(registry: &'a RouteRegistry) -> Self {
        Self { registry }
    }

    /// Reverses a named route and percent-encodes supplied path arguments.
    pub fn reverse_url(&self, name: &str, args: &[(&str, &str)]) -> Option<String> {
        self.registry.reverse_url(name, args)
    }

    /// Builds an external URI from a root-relative path and optional query.
    ///
    /// Returns an error for a missing public origin or an invalid path. Uses no request headers.
    pub fn absolute_uri(&self, path: &str) -> Result<Uri, crate::AbsoluteUriError> {
        super::origin::absolute(self.registry.public_origin.as_ref(), path)
    }

    /// Issues a reusable GET/HEAD bearer URI for a named route requiring `SignedUri`.
    /// Authorize sharing first. TTL must be whole seconds from one second through seven days.
    pub fn signed_uri(
        &self,
        name: &str,
        args: &[(&str, &str)],
        ttl: std::time::Duration,
    ) -> Result<Uri, super::SignedUriError> {
        use super::{SignedUriError as E, signed_uri};
        let origin = self
            .registry
            .public_origin
            .as_ref()
            .ok_or(E::MissingOrigin)?;
        let entry = self.registry.names.get(name).ok_or(E::UnknownRoute)?;
        let id = entry.signed.ok_or(E::IneligibleRoute)?;
        let key = self
            .registry
            .keys
            .as_deref()
            .and_then(|keys| keys.first())
            .ok_or(E::InsecureOrigin)?;
        let path = signed_uri::render(&entry.path, args)?;
        if self.registry.resolve_url(&Method::GET, &path) != Some(id)
            || self
                .registry
                .resolve_url(&Method::HEAD, &path)
                .is_some_and(|other| other != id)
        {
            return Err(E::IneligibleRoute);
        }
        let query = signed_uri::issue(key, origin, name, &path, ttl)?;
        self.absolute_uri(&format!("{path}?{query}"))
            .map_err(|_| E::InvalidPath)
    }

    pub(crate) fn verify_signed(&self, name: &str, uri: &Uri) -> bool {
        self.registry
            .public_origin
            .as_ref()
            .zip(self.registry.keys.as_deref())
            .is_some_and(|(origin, keys)| super::signed_uri::verify(keys, origin, name, uri))
    }

    /// Resolves the operation dispatched for one HTTP method and URL.
    pub fn resolve_url(&self, method: Method, url: &str) -> Option<OperationId> {
        self.registry.resolve_url(&method, url)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routes::Methods;

    fn route(name: &str, path: &str, methods: Methods) -> Operation {
        let mut operation = Operation::from_api_doc(name, path);
        operation.kind = OperationKind::Route;
        operation.name = name.to_string();
        operation.methods = methods;
        operation.hidden = false;
        operation.trim = true;
        operation
    }

    /// Verifies reversal encodes values, ignores extras, and requires every placeholder.
    #[test]
    fn reverse_url_validates_arguments() -> Result<(), String> {
        let operations = [route("detail", "/items/{id}", Methods::GET)];
        let registry = RouteRegistry::build(operations.iter())?;
        assert_eq!(
            registry.reverse_url("detail", &[("id", "a/b c"), ("extra", "ignored")]),
            Some("/items/a%2Fb%20c".to_string())
        );
        assert_eq!(registry.reverse_url("detail", &[]), None);
        assert_eq!(registry.reverse_url("missing", &[]), None);
        Ok(())
    }

    /// Verifies resolution follows method, query, fragment, and canonical path normalization.
    #[test]
    fn resolve_url_matches_runtime_route() -> Result<(), String> {
        let operations = [route("detail", "/items/{id}", Methods::GET)];
        let registry = RouteRegistry::build(operations.iter())?;
        let expected = operations.first().map(|operation| operation.id);
        assert_eq!(
            registry.resolve_url(&Method::GET, "/items/42/?view=full#section"),
            expected
        );
        assert_eq!(registry.resolve_url(&Method::POST, "/items/42"), None);
        assert_eq!(registry.resolve_url(&Method::GET, "not a URL"), None);
        Ok(())
    }

    /// Verifies conflicting patterns for one method fail during registry construction.
    #[test]
    fn conflicting_patterns_are_rejected() {
        let operations = [
            route("first", "/items/{id}", Methods::GET),
            route("second", "/items/{name}", Methods::GET),
        ];
        let result = RouteRegistry::build(operations.iter());
        assert!(result.is_err());
    }

    /// Verifies strict routes do not resolve their trailing-slash alternate.
    #[test]
    fn strict_route_rejects_slash_resolution() -> Result<(), String> {
        let mut operation = route("file", "/files/{id}", Methods::GET);
        operation.trim = false;
        let expected = operation.id;
        let registry = RouteRegistry::build([&operation].into_iter())?;
        assert_eq!(
            registry.resolve_url(&Method::GET, "/files/one"),
            Some(expected)
        );
        assert_eq!(registry.resolve_url(&Method::GET, "/files/one/"), None);
        Ok(())
    }

    /// Verifies reversal preserves a slashful declaration while both request shapes resolve.
    #[test]
    fn slashful_route_keeps_its_declared_public_path() -> Result<(), String> {
        let operation = route("docs", "/docs/", Methods::GET);
        let expected = operation.id;
        let registry = RouteRegistry::build([&operation].into_iter())?;

        assert_eq!(registry.reverse_url("docs", &[]), Some("/docs/".to_owned()));
        assert_eq!(registry.resolve_url(&Method::GET, "/docs"), Some(expected));
        assert_eq!(registry.resolve_url(&Method::GET, "/docs/"), Some(expected));
        Ok(())
    }
}
