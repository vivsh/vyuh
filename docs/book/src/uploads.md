# Uploads

Vyuh handles file uploads through route multipart wrappers and site file
storage. Multipart parsing belongs to `vyuh::routes`; uploaded/runtime file
persistence belongs to `site.file_storage()`.

Uploads are separate from assets. Assets are code-shipped files served from
bundles and copied by `collect_assets`. Uploads are runtime/user files stored by
the configured file storage backend.

## Overview

The main public pieces are:

- `MultipartForm<T>` for typed `multipart/form-data` requests.
- `MultipartData` for mapping a multipart request into a typed struct.
- `MultipartMap`, `MultipartSpec`, `FieldRule`, and `FileRule` for macro-less
  upload handling.
- `UploadedFile`, `UploadedText`, and `JsonPart<T>` for parsed multipart parts.
- `SiteConf::uploads(UploadConf)` for upload limits and local paths.
- `site.file_storage()` for saving accepted files.
- `LocalStorage` as the default file storage backend.

## Configuration

Configure upload limits and local storage paths on `SiteConf`:

```rust
use schemars::JsonSchema;
use vyuh::prelude::*;
use vyuh::file_storage::UploadConf;

let conf = SiteConf::default().uploads(UploadConf {
    dir: "media/uploads".into(),
    base_url: Some("/media/uploads".into()),
    temp_dir: Some("tmp/uploads".into()),
    max_request_bytes: 25 * 1024 * 1024,
    max_file_bytes: 10 * 1024 * 1024,
    max_files: 20,
    max_fields: 100,
    memory_threshold_bytes: 256 * 1024,
    ..UploadConf::default()
});
```

Small uploads stay in memory until `memory_threshold_bytes`. Larger uploads are
spooled to temporary files while the request is parsed. Oversized uploads stop
streaming and return `413`.

## Typed Uploads

Typed multipart parsing uses `MultipartData`:

```rust
use vyuh::prelude::*;
use vyuh::routes::{MultipartForm, UploadedFile};
use vyuh::MultipartData;
use schemars::JsonSchema;

#[derive(JsonSchema, MultipartData)]
struct AvatarUpload {
    display_name: String,
    #[upload(
        content_types = ["image/png", "image/jpeg"],
        extensions = ["png", "jpg", "jpeg"],
        sniff = "image",
        max_size = 2_000_000
    )]
    avatar: UploadedFile,
}

async fn upload(MultipartForm(input): MultipartForm<AvatarUpload>) {
    // input.avatar has passed the multipart rules above.
}
```

The derive generates the same `MultipartData` implementation that can be
written manually. The runtime API does not require macros.

## Macro-less Uploads

Use `MultipartMap` directly when the accepted fields are dynamic or when direct
registration is clearer:

```rust
use vyuh::prelude::*;
use vyuh::routes::multipart::{FileRule, FieldRule, MultipartMap, MultipartSpec};

async fn upload_avatar(site: Site, form: MultipartMap) -> Result<Data<UploadOut>, Error> {
    let form = form.validate(
        MultipartSpec::new()
            .text("display_name", FieldRule::new().required().max_length(80))
            .file(
                "avatar",
                FileRule::new()
                    .required()
                    .content_types(["image/png", "image/jpeg"])
                    .extensions(["png", "jpg", "jpeg"])
                    .sniff_image()
                    .max_size(2_000_000),
            ),
    )?;

    let saved = site.file_storage().save(form.file("avatar")?).await?;
    Ok(Data::new(UploadOut { url: site.file_storage().url(&saved) }))
}
```

`MultipartMap` parses the request first because it does not know the handler's
rules until `validate(...)` is called. `MultipartForm<T>` can reject disallowed
field names, declared content types, and extensions while streaming because the
spec is known before parsing.

## MIME Screening

Vyuh treats these as separate checks:

- declared multipart `Content-Type`;
- filename extension;
- sniffed MIME type from uploaded bytes.

`sniff_image()` uses the `infer` crate against a bounded byte prefix. It can
reject invalid image content before the full file is accepted or saved, but it
must read a small prefix first.

```rust
FileRule::new()
    .content_types(["image/png"])
    .extensions(["png"])
    .sniff_image()
```

Use `SniffRule::mime([...])` when the accepted sniffed MIME types are not just
images.

## File Storage

Save accepted files through `site.file_storage()`:

```rust
let saved = site.file_storage().save(&input.avatar).await?;
```

`LocalStorage` writes under `UploadConf::dir`. Generated names are
collision-resistant. `save_as(...)` validates an explicit key before writing:
absolute paths, `..`, backslashes, NUL bytes, and empty names are rejected.

`UploadedFile::file_name()` is client metadata only. Do not use it directly as a
storage name.

Persist the returned `StorageName` in your application. `open(&name)` provides
a streaming reader. `write(&name, reader)` accepts generated content or a byte
slice. Named writes replace the previous complete object on success. Deleting
a missing file succeeds. A configured public base lets `url(&name)` generate
links; it does not publish files or grant access. Local directories must be
owned by the deployment. Legacy repeated separators and dot components are
normalized. Rename any legacy key with a `.vyuh-stage-` component before upgrading.

### Publishing a stable work key

`write(key, reader)` is shorthand for `write_with_mode(key, reader, WriteMode::Overwrite)`.
Use `Create` when another worker may already have published a result:

```rust
use vyuh::{FileStorageError, WriteMode};

match store.write_with_mode(key, reader, WriteMode::Create).await {
    Ok(()) => { /* This write published the artifact. */ }
    Err(FileStorageError::AlreadyExists) => {
        let existing = store.open(key).await?;
        // Validate the existing artifact before using it.
    }
    Err(error) => return Err(error.into()),
}
```

Create does not reserve a key while generating bytes. The winner is decided
at publication; failed input is never visible at the destination. On local
storage the staged file is synced and hard-linked without replacement, then
the destination directory is synced. The filesystem must support both
operations. A directory-sync error after the link is not a conflict: the
complete file may already be visible. Later deletes and overwrites remain
possible. Key choice, validation and retry policy belong to the application.

On S3/R2, `Create` sends `If-None-Match: *` on the final PUT or multipart
completion. There is no existence probe. Inputs below 8 MiB use one PUT;
larger inputs use sequential 8 MiB parts (at most 10,000 parts, or
78.125 GiB per create). Only a destination 412 becomes `AlreadyExists`.
A 409 or a lost acknowledgement is **not** proof that another writer won.
Vyuh does not retry publication; reopen the key and validate its contents
before deciding whether to retry. Configure incomplete-upload lifecycle
cleanup for process loss or failed aborts. Other S3-compatible endpoints must
honor conditional writes, including on multipart completion.

### Named stores and listing

The top-level upload settings configure the store named `default`. To keep
private reports on a separate local mount, add a named store to the same settings:

```rust
use vyuh::{StoreName, StoreBackendConf, UploadConf};
const REPORTS: StoreName<'static> = StoreName::new("reports");

let uploads = UploadConf::default().store(REPORTS, StoreBackendConf::Local {
    dir: "private-reports".into(), base_url: None, nginx: None,
});
// Pass uploads to SiteConf::uploads at startup.
```

The existing `site.file_storage().save(&upload).await?` still uses the default.
`uploads.default_store(REPORTS)` selects a different unqualified default; it
does not migrate any objects. For variable placement, persist the selected
store's `name().as_str()` alongside the `StorageName` returned by `save`.
Resolve it later with `using(StoreName::new(&record.store))?`.

```rust
let reports = site.file_storage().using(REPORTS)?;
reports.write("2026/may.pdf", reader).await?;
let page = reports.list().prefix("2026/").limit(100).await?;
if let Some(cursor) = page.next_cursor.as_deref() {
    let next = reports.list().prefix("2026/").limit(100).after(cursor).await?;
}
// After checking the caller's right to this report:
let download = files.using(REPORTS)?.serve("2026/may.pdf").await?;
// Removal is idempotent, including on named mounts:
reports.delete("2026/may.pdf").await?;
```

Exact-key operations accept string slices or validated keys. Selection never
falls back on an unknown store, missing object, or unsupported operation.
Keep local roots, remote namespaces, and private Nginx locations disjoint;
mount aliases or two hostnames addressing the same bucket are a deployment concern.

**Disk listing:** `list().await?` starts at the root and defaults to 100 names
(1–1000 allowed). Prefixes are literal and case-sensitive: `2026/` matches
children, while `2026` also matches `2026-summary.pdf`. Empty results are
successful. Each page rescans the matching subtree on the blocking pool and
holds at most one more candidate than the limit, plus the directory stack.
Staging files and symlinks are excluded. A stable tree lists in lexical
order; concurrent changes are not a snapshot. Reuse a cursor only with the
same store, prefix and limit. Restart after a store relocation or secret rotation.

### Authorized downloads

```rust
#[bundles::route(path = "/reports/{id}")]
async fn download(files: Files, user: AuthUser, reports: Reports, Path(id): Path<i64>)
    -> Result<FileResponse, Error> {
    let report = reports.require_read_access(&user, id).await?;
    Ok(files.serve(&report.storage_name).await?
        .content_type("application/pdf")?.attachment("report.pdf")?)
}
```

For direct registration, use the same function without the attribute:

```rust
let bundle = bundles::bundle([bundles::route(download, RouteConf {
    name: "download".into(), path: "/reports/{id}".into(),
    methods: Methods::GET, trim: true,
})]);
```

`Reports` is the application's service. GET streams bytes,
HEAD returns metadata, and a single byte range can return 206 or 416.
Multiple ranges use a full response. Private downloads default to
`application/octet-stream`, `Cache-Control: private, no-store` and
`X-Content-Type-Options: nosniff`. Use `content_type` only for a concrete media
type known to the application, not an unverified upload header. It composes
with `attachment` in either order. Neither reads any bytes. Named storage uses
the same API: `files.using(REPORTS)?.serve(&report.storage_name).await?`.
Authenticated downloads need no signed link. To deliberately share a download,
use a [signed read route](routes.md#sharing-a-read-route) and check current
application policy before opening the file.

For Nginx, set `uploads.nginx.internal_prefix` to `/_private/` and
`uploads.nginx.trusted_peers` to the immediate proxy addresses. Example:

```nginx
location / {
    proxy_set_header X-Vyuh-Accel 1;
    proxy_pass http://vyuh;
}
location /_private/ {
    internal;
    alias /srv/uploads/;
    disable_symlinks on;
    max_ranges 1;
    if_modified_since before;
    types { }
    default_type application/octet-stream;
    add_header Cache-Control "private, no-store" always;
    add_header X-Content-Type-Options nosniff always;
}
```

The proxy must overwrite that marker and exclusively control the trusted
connection path. Direct connections stream through Vyuh. Keep the upload root
outside public static directories. Vyuh sets presentation headers on its handoff
response. Nginx's internal location determines the final response; configure
and verify its media type, disposition, caching and nosniff behavior there.

### S3 and Cloudflare R2

Enable Cargo feature `storage-r2` for Cloudflare R2 or `storage-s3` for AWS S3.
Both enable the same S3-compatible client; neither is included in a local-only
build by default. The configured endpoint selects the service. For example, an
R2 mount alongside the existing default uses these deployment settings:

```toml
[[uploads.stores]]
name = "reports"
backend = "s3"
bucket = "private-reports"
region = "auto"
endpoint = "https://<ACCOUNT_ID>.r2.cloudflarestorage.com"
credential_env_prefix = "REPORTS_"
```

For a default cloud store, set `uploads.s3.bucket`,
`uploads.s3.region` and optionally `endpoint` and `prefix`. R2 uses region
`auto` and the account's HTTPS S3 API endpoint. Supply deployment credentials
through the AWS credential environment or workload identity. The cloud SDK
validates HTTPS certificates using the platform trust store. For private
objects set `uploads.base_url` to null and link to the authorized route.
The same handler streams through Vyuh. Upstream ranged GETs use a HEAD to
pin the bytes to the observed object version or ETag. Configure the bucket's
incomplete multipart upload lifecycle rule for worker loss or cancelled
uploads. If a write loses its final acknowledgement, check the object before
retrying with a fresh reader.

For a named S3 store, use `StoreBackendConf::S3 { location, base_url }`.
Setting `S3Conf.credential_env_prefix` to `Some("REPORTS_".into())` requires
`REPORTS_AWS_ACCESS_KEY_ID` and `REPORTS_AWS_SECRET_ACCESS_KEY`, optionally
`REPORTS_AWS_SESSION_TOKEN`; missing credentials never select ambient credentials.
S3/R2 **listing is disabled**: `list()` returns `FileStorageError::Unsupported`
without making a provider request. This does not affect reads, writes, deletes
or authorized file delivery.

## Failure Modes

Multipart failures use the normal Vyuh error pipeline:

- malformed multipart returns `400`;
- unsupported declared or sniffed file type returns `415`;
- request or file size limit failures return `413`;
- validation failures return `422`;
- storage failures become `vyuh::Error`.

HTTP responses are rendered through the configured `ErrorView`/`ErrorReport`
handlers. See [Errors](errors.md).

## OpenAPI

`MultipartForm<T>` documents a `multipart/form-data` request body. When `T`
derives `MultipartData`, the generated OpenAPI also includes the multipart
rules from `T::multipart_spec()`.

`UploadedFile` fields are rendered as binary string fields:

```yaml
type: string
format: binary
```

`Vec<UploadedFile>` is rendered as an array of binary strings, and optional file
fields are omitted from the required list. File content type rules are emitted
through OpenAPI `encoding`, while Vyuh-specific upload constraints use
`x-vyuh-upload-*` vendor extensions for content types, extensions, max bytes,
sniffing, and repeated fields.

Validation metadata for ordinary DTO fields is published when a route uses
`Valid<MultipartForm<T>>`; upload constraints are published for typed multipart
forms because they are part of the request contract.

## Examples

The snippets in this chapter cover basic typed uploads, MIME and extension
checks, sniffing, size limits, `MultipartMap`, `MultipartSpec`, and large upload
configuration.

## Current Limitations

- Multipart handling is route-only.
- There is no cross-store listing, migration or replication.
- Sniffing can reject after a bounded prefix is read, not before any bytes are
  received.
- Uploads are runtime files; static assets remain a separate subsystem.
