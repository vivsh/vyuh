use axum::http::{Uri, uri::PathAndQuery};

/// Failure to construct an externally visible site URI.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum AbsoluteUriError {
    /// No canonical public origin was supplied at site build.
    #[error("set SiteConf.public_origin to the site's external HTTP(S) origin")]
    MissingOrigin,
    /// The supplied reference cannot be used as an origin-relative path.
    #[error("expected a root-relative path with optional query")]
    InvalidPath,
}

impl From<AbsoluteUriError> for crate::Error {
    fn from(error: AbsoluteUriError) -> Self {
        Self::other(error)
    }
}

/// Validates the complete authority without accepting URL-parser repairs.
pub(crate) fn parse_public_origin(raw: &str) -> Result<Uri, crate::conf::ConfError> {
    let invalid = || crate::conf::ConfError::InvalidValue {
        field: "public_origin".into(),
        reason: "expected an HTTP(S) origin with no credentials, path, query or fragment".into(),
        expected: Some("https://app.example.com".into()),
    };
    let uri: Uri = raw.parse().map_err(|_| invalid())?;
    let url = url::Url::parse(raw).map_err(|_| invalid())?;
    if !matches!(uri.scheme_str(), Some("http" | "https"))
        || url.host().is_none()
        || raw.contains(['@', '?', '#', '\\'])
        || raw.bytes().any(|b| b <= b' ' || b == 127)
        || uri.path() != "/"
    {
        return Err(invalid());
    }
    Ok(uri)
}

/// Preserves the encoded path and query and supplies the validated scheme and authority.
pub(crate) fn absolute(origin: Option<&Uri>, path: &str) -> Result<Uri, AbsoluteUriError> {
    let origin = origin.ok_or(AbsoluteUriError::MissingOrigin)?;
    if !path.starts_with('/')
        || path.starts_with("//")
        || path.contains(['#', '\\'])
        || path.bytes().any(|b| b <= b' ' || b == 127)
    {
        return Err(AbsoluteUriError::InvalidPath);
    }
    let mut parts = origin.clone().into_parts();
    parts.path_and_query = Some(
        path.parse::<PathAndQuery>()
            .map_err(|_| AbsoluteUriError::InvalidPath)?,
    );
    Uri::from_parts(parts).map_err(|_| AbsoluteUriError::InvalidPath)
}

#[cfg(test)]
#[path = "tests/origin.rs"]
mod tests;
