mod conf;
mod diagnostics;
pub use routes::{AbsoluteUriError, SignedUri, SignedUriError};
mod site;
pub use diagnostics::BuildDiagnostic;

extern crate self as vyuh;

pub mod apidocs;
pub mod assets;
#[path = "auth/mod.rs"]
pub mod auth;
pub mod bundles;
pub mod cache;
pub mod callables;
pub mod channels;
pub mod collectors;
pub mod commands;
pub mod console;
pub mod db;
mod db_notify;
pub mod email;
pub mod embed;
pub mod emitters;
pub mod errors;
pub mod file_storage;
pub mod logging;
#[cfg(feature = "mcp")]
pub mod mcp;
pub mod middlewares;
pub(crate) mod notifiers;
pub mod observability;
pub mod prelude;
pub(crate) mod schedulers;
pub(crate) mod scopes;
pub mod services;
pub mod signals;

pub mod tasks;
pub mod templates;
pub mod testing;
pub mod utils;
pub mod validation;
pub mod validators;
mod watch;

pub mod routes;
mod schema_assets;
mod slash;
/// Optional synchronous workflow graph API used by Flow factories.
#[cfg(feature = "pravah")]
pub use ::pravah;
pub use callables::{Data, DataValue, Operation, OperationId, OperationKind, Operations};
pub use commands::CommandError;
pub use conf::{DeploymentMode, SiteConf};
pub use console::{CONSOLE_AUDIENCE, ConsoleAccess};
pub use errors::{
    Error, ErrorCommandContext, ErrorContext, ErrorKind, ErrorRenderContext, ErrorRenderTarget,
    ErrorReport, ErrorRequestContext, ErrorSourceKind, ErrorView, HttpErrorRenderMode,
};
pub use file_storage::{
    DEFAULT_STORE, FileStorage, FileStorageError, FileStores, LocalStorage, NamedStoreConf,
    NginxConf, S3Conf, StorageBackend, StorageList, StorageName, StoragePage, StoreBackendConf,
    StoreName, UploadConf, WriteMode,
};
pub use serde;
pub use site::{PartialSite, Site, SiteBuilder, SiteConfig, SiteError};
pub use slash::SiteService;
pub use validation::{
    Valid, ValidRejection, Validate, ValidationError, ValidationReport, ValidationSchema,
};
pub use vyuh_macros::{MultipartData, test};

/// Generates ordinary structs from explicitly selected source fields.
/// The selected fields retain their types and annotations; incompatible
/// derives fail with the normal Rust diagnostics.
///
/// ```compile_fail,E0204
/// #[vyuh::subset(CopyRow(name), derive(Copy, Clone))]
/// struct Source {
///     name: String,
/// }
/// ```
pub use vyuh_macros::subset;
