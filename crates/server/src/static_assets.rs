//! Static asset serving via `rust-embed` + `mime_guess`.
//!
//! Embeds the React SPA from `ui/dist` at compile time for single-binary
//! packaging. The path uses `$CARGO_MANIFEST_DIR/../../ui/dist` because
//! `rust-embed` resolves relative to the consuming crate's manifest directory.
//! Initially this compiles against the committed placeholder `ui/dist/index.html`;
//! the real assets are embedded when the server binary is rebuilt after the UI
//! build completes.
//!
//! Embedded assets are served zero-copy when the underlying data is statically
//! borrowed (release mode). In debug mode, `rust-embed` returns owned data which
//! requires an allocation.

use std::borrow::Cow;

use axum::body::Bytes;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use rust_embed::RustEmbed;

/// Embedded static assets from `ui/dist`.
#[derive(RustEmbed)]
#[folder = "../../ui/dist"]
struct Assets;

/// Serves an embedded static asset or falls back to `index.html` for SPA routing.
///
/// Strips the leading `/` from the request path, looks up the embedded asset,
/// and returns it with the correct MIME type. Unknown paths fall through to
/// `index.html` for client-side routing. Returns 404 only if `index.html` is
/// missing from the embedded assets.
pub async fn static_handler(uri: axum::http::Uri) -> Response {
    let path = uri.path().trim_start_matches('/');

    serve_asset(path).unwrap_or_else(serve_index)
}

/// Serves a specific embedded asset by path.
fn serve_asset(path: &str) -> Option<Response> {
    let file = Assets::get(path)?;
    let mime = mime_guess::from_path(path).first_or_octet_stream();

    Some(build_response(file.data, mime.as_ref()))
}

/// Serves `index.html` as the SPA fallback.
fn serve_index() -> Response {
    let Some(file) = Assets::get("index.html") else {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    };

    build_response(file.data, "text/html; charset=utf-8")
}

/// Builds an HTTP response with the given body and content type.
///
/// Uses zero-copy `Bytes::from_static` when `rust-embed` returns borrowed data
/// (release mode). Falls back to an owned `Bytes` allocation in debug mode.
fn build_response(body: Cow<'static, [u8]>, content_type: &str) -> Response {
    let bytes = match body {
        Cow::Borrowed(slice) => Bytes::from_static(slice),
        Cow::Owned(vec) => Bytes::from(vec),
    };

    ([(header::CONTENT_TYPE, content_type)], bytes).into_response()
}

#[cfg(test)]
mod tests {
    use super::Assets;

    #[test]
    fn index_html_is_embedded() {
        let file = Assets::get("index.html");

        assert!(file.is_some());
    }
}
