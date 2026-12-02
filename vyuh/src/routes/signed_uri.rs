//! Exact-resource bearer grants for explicitly guarded read routes.
use crate::{
    DeploymentMode, Operation, OperationId, Site, SiteConf,
    auth::{KeySource, SecretRing},
    callables::{ArgPart, IntoArgPart},
    conf::ConfError,
};
use axum::{
    extract::{FromRequestParts, OriginalUri, Request},
    handler::Handler,
    http::{HeaderValue, Method, StatusCode, Uri, header, request::Parts},
    response::{IntoResponse, Response},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use ring::hmac;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use subtle::ConstantTimeEq;

const PURPOSE: &[u8] = b"vyuh signed-uri read v1";
const PREFIX: &str = "vyuh_sig=v1.";
const MAX_SECONDS: u64 = 7 * 24 * 60 * 60;
const ESCAPE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// Proof that this request presented an unexpired bearer link for this exact read route.
/// Does not authenticate a user or replace application authorization.
#[derive(Clone, Copy)]
pub struct SignedUri(());

/// Link issuance failures. Errors never contain the signed link or its credential.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum SignedUriError {
    /// No external origin is configured.
    #[error("set SiteConf.public_origin before issuing links")]
    MissingOrigin,
    /// HTTP is not allowed outside loopback development.
    #[error("signed URIs require HTTPS except on a loopback development origin")]
    InsecureOrigin,
    /// The named route does not exist.
    #[error("unknown route name")]
    UnknownRoute,
    /// The route is not guarded, or this path would select a different read operation.
    #[error("the path must select the named SignedUri handler for GET and HEAD")]
    IneligibleRoute,
    /// The parameter set or resource path is ambiguous or unsupported.
    #[error("use literal path segments and supply each single-segment parameter exactly once")]
    InvalidPath,
    /// The lifetime or clock cannot produce a valid deadline.
    #[error("use a whole-second TTL from one second through seven days and a valid system clock")]
    InvalidExpiry,
}

impl From<SignedUriError> for crate::Error {
    fn from(error: SignedUriError) -> Self {
        Self::other(error)
    }
}

impl IntoArgPart for SignedUri {
    fn into_arg_part() -> ArgPart {
        ArgPart::SignedUri
    }
}

impl FromRequestParts<Site> for SignedUri {
    type Rejection = StatusCode;
    async fn from_request_parts(parts: &mut Parts, _: &Site) -> Result<Self, Self::Rejection> {
        parts
            .extensions
            .get::<Self>()
            .copied()
            .ok_or(StatusCode::FORBIDDEN)
    }
}

/// Validate the guard at registration; optional/fallible proof is never a sharing policy.
pub(crate) fn guarded(op: &Operation) -> Result<bool, String> {
    fn inspect(part: &ArgPart, optional: bool) -> Result<bool, &'static str> {
        match part {
            ArgPart::SignedUri if optional => Err("SignedUri must be required"),
            ArgPart::SignedUri => Ok(true),
            ArgPart::Optional(p) | ArgPart::Fallible(p) => inspect(p, true),
            ArgPart::Composite(parts) => parts
                .iter()
                .try_fold(false, |found, p| Ok(found | inspect(p, optional)?)),
            _ => Ok(false),
        }
    }
    let required = op
        .args
        .iter()
        .try_fold(false, |found, a| {
            Ok::<_, &str>(found | inspect(&a.part, false)?)
        })
        .map_err(|reason| format!("route '{}': {reason}", op.name))?;
    if required && op.methods != super::Methods::GET {
        return Err(format!(
            "route '{}': SignedUri requires GET with implicit HEAD",
            op.name
        ));
    }
    Ok(required)
}

/// Wrap only the selected handler; the signature covers the canonical slash shape itself.
pub(crate) async fn dispatch<H, T>(handler: H, site: Site, mut req: Request) -> Response
where
    H: Handler<T, Site>,
    T: 'static,
{
    let uri = req
        .extensions()
        .get::<OriginalUri>()
        .map_or(req.uri(), |u| &u.0);
    let valid = matches!(*req.method(), Method::GET | Method::HEAD)
        && req
            .extensions()
            .get::<OperationId>()
            .and_then(|id| site.operations().find(*id))
            .is_some_and(|op| site.routes().verify_signed(&op.name, uri));
    let mut response = if valid {
        req.extensions_mut().insert(SignedUri(()));
        handler.call(req, site).await
    } else {
        StatusCode::FORBIDDEN.into_response()
    };
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    response
}

/// Derive only signed-route keys, refusing the publicly known development secret even as a fallback.
pub(super) fn keys(
    conf: &SiteConf,
    ring: &SecretRing,
    origin: Option<&Uri>,
) -> Result<Option<Box<[hmac::Key]>>, ConfError> {
    let known = crate::conf::default_secret_key();
    if conf.secret_key == known || conf.secret_key_fallbacks.contains(&known) {
        return Err(ConfError::InvalidValue {
            field: if conf.secret_key == known {
                "secret_key"
            } else {
                "secret_key_fallbacks"
            }
            .into(),
            reason: "a SignedUri route cannot use the known development secret".into(),
            expected: Some("configure private random site keys".into()),
        });
    }
    if !origin.is_some_and(|uri| {
        uri.scheme_str() == Some("https")
            || (conf.deployment == DeploymentMode::Development
                && uri.host().is_some_and(|host| {
                    host == "localhost"
                        || host
                            .trim_matches(['[', ']'])
                            .parse::<std::net::IpAddr>()
                            .is_ok_and(|ip| ip.is_loopback())
                }))
    }) {
        return Ok(None);
    }
    Ok(Some(
        ring.derived_verification(&KeySource::site_secret(), PURPOSE, 32)
            .map_err(ConfError::Auth)?
            .into_iter()
            .map(|k| hmac::Key::new(hmac::HMAC_SHA256, &k))
            .collect(),
    ))
}

fn param(segment: &str) -> Option<&str> {
    segment.strip_prefix('{')?.strip_suffix('}')
}

/// Restrict templates to unambiguous literal and whole-segment named captures.
pub(crate) fn validate_template(template: &str) -> Result<(), SignedUriError> {
    let body = template
        .strip_prefix('/')
        .ok_or(SignedUriError::InvalidPath)?;
    if body.is_empty() {
        return Ok(());
    }
    let mut captures = std::collections::BTreeSet::new();
    for segment in body.strip_suffix('/').unwrap_or(body).split('/') {
        if param(segment).is_some_and(|key| !captures.insert(key)) {
            return Err(SignedUriError::InvalidPath);
        }
        let literal = param(segment).unwrap_or(segment);
        if literal.is_empty()
            || matches!(literal, "." | "..")
            || !literal
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~'))
        {
            return Err(SignedUriError::InvalidPath);
        }
    }
    Ok(())
}

/// Build one exact path from raw values; never repair dot segments, separators or pre-encoded input.
pub(super) fn render(template: &str, args: &[(&str, &str)]) -> Result<String, SignedUriError> {
    let mut path = String::with_capacity(template.len());
    let mut used = 0;
    for segment in template.split('/').skip(1) {
        path.push('/');
        if let Some(key) = param(segment) {
            let mut values = args.iter().filter(|(k, _)| *k == key);
            let (_, value) = values.next().ok_or(SignedUriError::InvalidPath)?;
            if values.next().is_some()
                || value.is_empty()
                || matches!(*value, "." | "..")
                || value.contains(['/', '\\', '%', '?', '#'])
                || value.chars().any(char::is_control)
            {
                return Err(SignedUriError::InvalidPath);
            }
            use std::fmt::Write;
            write!(path, "{}", utf8_percent_encode(value, ESCAPE))
                .map_err(|_| SignedUriError::InvalidPath)?;
            used += 1;
        } else {
            path.push_str(segment);
        }
    }
    (used == args.len())
        .then_some(path)
        .ok_or(SignedUriError::InvalidPath)
}

/// Length-frame each variable field. GET and HEAD intentionally share one read-purpose key.
fn tag(key: &hmac::Key, origin: &Uri, name: &str, path: &str, expiry: u64) -> Option<hmac::Tag> {
    let mut ctx = hmac::Context::with_key(key);
    for field in [
        origin.scheme_str()?,
        origin.authority()?.as_str(),
        name,
        path,
    ] {
        ctx.update(&(field.len() as u64).to_be_bytes());
        ctx.update(field.as_bytes());
    }
    ctx.update(&expiry.to_be_bytes());
    Some(ctx.sign())
}

fn clock() -> Option<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(|v| v.as_secs())
}

/// Issue an absolute wall-clock expiry; neither the caller's request nor provider state participates.
pub(super) fn issue(
    key: &hmac::Key,
    origin: &Uri,
    name: &str,
    path: &str,
    ttl: Duration,
) -> Result<String, SignedUriError> {
    if ttl.subsec_nanos() != 0 || !(1..=MAX_SECONDS).contains(&ttl.as_secs()) {
        return Err(SignedUriError::InvalidExpiry);
    }
    let exp = clock()
        .and_then(|now| now.checked_add(ttl.as_secs()))
        .ok_or(SignedUriError::InvalidExpiry)?;
    let mac = tag(key, origin, name, path, exp).ok_or(SignedUriError::MissingOrigin)?;
    Ok(format!("{PREFIX}{exp}.{}", URL_SAFE_NO_PAD.encode(mac)))
}

/// Parse the entire raw query; form decoding, duplicate fields and noncanonical tags are never accepted.
pub(super) fn verify(keys: &[hmac::Key], origin: &Uri, name: &str, uri: &Uri) -> bool {
    let Some((exp, encoded)) = uri
        .query()
        .filter(|q| q.len() <= PREFIX.len() + 20 + 1 + 43)
        .and_then(|q| q.strip_prefix(PREFIX))
        .and_then(|s| s.split_once('.'))
    else {
        return false;
    };
    if exp.len() > 20
        || exp.starts_with('0')
        || !exp.bytes().all(|b| b.is_ascii_digit())
        || encoded.len() != 43
    {
        return false;
    }
    let Some((expiry, now)) = exp.parse::<u64>().ok().zip(clock()) else {
        return false;
    };
    if expiry <= now {
        return false;
    }
    let mut decoded = [0u8; 33];
    let Ok(32) = URL_SAFE_NO_PAD.decode_slice(encoded, &mut decoded) else {
        return false;
    };
    keys.iter().any(|k| {
        tag(k, origin, name, uri.path(), expiry)
            .is_some_and(|t| bool::from(t.as_ref().ct_eq(&decoded[..32])))
    })
}

#[cfg(test)]
#[path = "tests/signed_uri.rs"]
mod tests;
