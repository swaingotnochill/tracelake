//! Serves the built web viewer under `/ui`: static files from one directory,
//! with `index.html` answering every path that is not a file so that the
//! viewer's client-side routes survive a reload.

use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use std::path::{Path as FilePath, PathBuf};

use crate::AppState;

/// Directory the viewer is served from when `TRACELAKE_UI_DIR` is unset,
/// relative to the server's working directory. `npm run build` in
/// `tracelake-ui` writes it.
pub const DEFAULT_UI_DIR: &str = "tracelake-ui/dist";

/// The viewer's entry page, also the answer for every client-side route.
const INDEX_FILE: &str = "index.html";

/// Subdirectory of content-hashed build output. A file name there never
/// changes meaning, so browsers may keep it; a missing one is a 404 rather
/// than the entry page.
const ASSETS_DIR: &str = "assets";

/// Makes the browser revalidate: the entry page names the current assets.
const CACHE_REVALIDATE: &str = "no-cache";

/// One year, the conventional "forever" for content-hashed files.
const CACHE_IMMUTABLE: &str = "public, max-age=31536000, immutable";

/// Content type of the plain-text answers.
const TEXT_PLAIN: &str = "text/plain; charset=utf-8";

/// Body of the 404 sent while the viewer has not been built.
const NOT_BUILT_MESSAGE: &str = "The TraceLake web viewer is not built. Build it with: \
cd tracelake-ui && npm install && npm run build \
(or set TRACELAKE_UI_DIR to a built dist directory).\n";

/// Body of the 404 for a refused path or a missing asset.
const NOT_FOUND_MESSAGE: &str = "Not found.\n";

/// What a request path below `/ui/` asks for.
#[derive(Debug, PartialEq, Eq)]
enum Target {
    /// The entry page: the root, or a path that cannot name a servable file
    /// and is therefore one of the viewer's own routes.
    Index,
    /// A file at this path relative to the viewer directory, if it exists.
    File(PathBuf),
    /// A path that tries to leave the viewer directory, or one below
    /// `assets/` that cannot name a servable file.
    Refused,
}

/// Serves the viewer's entry page at `/ui` and `/ui/`.
pub async fn get_ui_index(State(state): State<AppState>) -> Response {
    serve(&state.ui_dir, "").await
}

/// Serves one file of the viewer, or its entry page when the path names no
/// file. The path arrives percent-decoded.
pub async fn get_ui_file(State(state): State<AppState>, Path(path): Path<String>) -> Response {
    serve(&state.ui_dir, &path).await
}

async fn serve(ui_dir: &FilePath, request_path: &str) -> Response {
    let Ok(root) = tokio::fs::canonicalize(ui_dir).await else {
        return not_found(NOT_BUILT_MESSAGE);
    };
    // A directory without the entry page is not a built viewer, whatever
    // else it holds, and none of it is served.
    let index = FilePath::new(INDEX_FILE);
    if file_inside(&root, index).await.is_none() {
        return not_found(NOT_BUILT_MESSAGE);
    }

    let relative = match classify(request_path) {
        Target::Refused => return not_found(NOT_FOUND_MESSAGE),
        Target::Index => index.to_path_buf(),
        Target::File(relative) => relative,
    };
    if let Some(bytes) = read_inside(&root, &relative).await {
        return file_response(&relative, bytes);
    }
    if relative.starts_with(ASSETS_DIR) {
        return not_found(NOT_FOUND_MESSAGE);
    }

    match read_inside(&root, index).await {
        Some(bytes) => file_response(index, bytes),
        None => not_found(NOT_BUILT_MESSAGE),
    }
}

/// Maps a decoded request path to a target without reading any file. A `..`
/// part, a backslash, or a control character is refused outright. An empty
/// part or one that starts with a dot never names a servable file, so hidden
/// files stay out of reach: such a path is a client-side route (ids may start
/// with a dot), except below `assets/`, where nothing is a route. What is
/// left is a chain of plain names, which cannot climb out of a directory.
fn classify(request_path: &str) -> Target {
    let parts: Vec<&str> = request_path.split('/').collect();

    if parts
        .iter()
        .any(|part| *part == ".." || part.contains('\\') || part.chars().any(char::is_control))
    {
        return Target::Refused;
    }
    if parts
        .iter()
        .any(|part| part.is_empty() || part.starts_with('.'))
    {
        return if parts.len() > 1 && parts[0] == ASSETS_DIR {
            Target::Refused
        } else {
            Target::Index
        };
    }

    Target::File(parts.iter().collect())
}

/// Resolves a regular file below `root`, which must be canonical. A symlink
/// is followed only when it resolves inside `root`; anything else is absent.
async fn file_inside(root: &FilePath, relative: &FilePath) -> Option<PathBuf> {
    let resolved = tokio::fs::canonicalize(root.join(relative)).await.ok()?;
    if !resolved.starts_with(root) {
        return None;
    }
    if !tokio::fs::metadata(&resolved).await.ok()?.is_file() {
        return None;
    }

    Some(resolved)
}

/// Reads a regular file below `root`; see [`file_inside`].
async fn read_inside(root: &FilePath, relative: &FilePath) -> Option<Vec<u8>> {
    tokio::fs::read(file_inside(root, relative).await?)
        .await
        .ok()
}

fn file_response(relative: &FilePath, bytes: Vec<u8>) -> Response {
    let cache_control = if relative.starts_with(ASSETS_DIR) {
        CACHE_IMMUTABLE
    } else {
        CACHE_REVALIDATE
    };

    (
        [
            (header::CONTENT_TYPE, content_type(relative)),
            (header::CACHE_CONTROL, cache_control),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        bytes,
    )
        .into_response()
}

fn not_found(message: &'static str) -> Response {
    (
        StatusCode::NOT_FOUND,
        [
            (header::CONTENT_TYPE, TEXT_PLAIN),
            (header::CACHE_CONTROL, CACHE_REVALIDATE),
        ],
        message,
    )
        .into_response()
}

/// Content type for a file, chosen by its extension; unknown extensions are
/// sent as opaque bytes.
fn content_type(path: &FilePath) -> &'static str {
    let extension = path
        .extension()
        .and_then(|extension| extension.to_str())
        .map(str::to_ascii_lowercase);

    match extension.as_deref() {
        Some("html" | "htm") => "text/html; charset=utf-8",
        Some("js" | "mjs") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("json" | "map") => "application/json",
        Some("webmanifest") => "application/manifest+json",
        Some("txt") => TEXT_PLAIN,
        Some("svg") => "image/svg+xml",
        Some("png") => "image/png",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("gif") => "image/gif",
        Some("webp") => "image/webp",
        Some("ico") => "image/x-icon",
        Some("woff") => "font/woff",
        Some("woff2") => "font/woff2",
        Some("ttf") => "font/ttf",
        Some("wasm") => "application/wasm",
        _ => "application/octet-stream",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_names_are_files_and_everything_else_is_a_route_or_refused() {
        assert_eq!(
            classify("assets/app-abc123.js"),
            Target::File(PathBuf::from("assets/app-abc123.js"))
        );

        // Not files: the root, empty parts, and anything hidden. Ids in the
        // viewer's routes may start with a dot.
        for route in [
            "",
            "acme/prod/",
            "a//b",
            "t/acme/.dotns",
            "t/acme/odd/trace/.hidden",
            ".env",
            ".git/config",
            "./index.html",
            "...",
            "..a",
        ] {
            assert_eq!(classify(route), Target::Index, "{route:?}");
        }

        for refused in [
            "..",
            "../Cargo.toml",
            "assets/../../Cargo.toml",
            "a/b/..",
            "..\\Cargo.toml",
            "assets\\..\\x",
            "a\u{0}b",
            "//../x",
            "assets/.secret",
            "assets/",
            "assets//x.js",
            "assets/sub/.hidden.js",
        ] {
            assert_eq!(classify(refused), Target::Refused, "{refused:?}");
        }
    }

    #[test]
    fn a_file_target_is_always_relative_and_never_climbs() {
        for path in ["index.html", "assets/x.js", "a/b/c.d.e", "a..", "C:x"] {
            let Target::File(relative) = classify(path) else {
                panic!("{path:?} should name a file");
            };
            assert!(relative.is_relative());
            assert!(
                relative
                    .components()
                    .all(|part| matches!(part, std::path::Component::Normal(_)))
            );
        }
    }

    #[test]
    fn content_types_follow_the_extension() {
        for (name, expected) in [
            ("index.html", "text/html; charset=utf-8"),
            ("assets/app.js", "text/javascript; charset=utf-8"),
            ("assets/chunk.mjs", "text/javascript; charset=utf-8"),
            ("assets/app.css", "text/css; charset=utf-8"),
            ("data.json", "application/json"),
            ("assets/app.js.map", "application/json"),
            ("site.webmanifest", "application/manifest+json"),
            ("robots.txt", "text/plain; charset=utf-8"),
            ("logo.svg", "image/svg+xml"),
            ("logo.PNG", "image/png"),
            ("photo.jpg", "image/jpeg"),
            ("photo.jpeg", "image/jpeg"),
            ("favicon.ico", "image/x-icon"),
            ("font.woff", "font/woff"),
            ("font.woff2", "font/woff2"),
            ("unknown.bin", "application/octet-stream"),
            ("no-extension", "application/octet-stream"),
        ] {
            assert_eq!(content_type(FilePath::new(name)), expected, "{name}");
        }
    }
}
