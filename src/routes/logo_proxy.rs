use axum::extract::{Path, Query, State};
use axum::response::Response;
use axum::http::header;
use serde::Deserialize;
use crate::services::logo_resolver::LogoProxyResponse;

#[derive(Deserialize)]
pub struct LogoQuery {
    size: Option<u32>,
}

pub async fn logo_proxy(
    State(state): State<crate::state::AppState>,
    Path(rest): Path<String>,
    Query(q): Query<LogoQuery>,
) -> Response {
    // Path format: "logo.dev/AAPL" (provider/ticker)
    // For now we only proxy Logo.dev
    let parts: Vec<&str> = rest.splitn(2, '/').collect();
    if parts.len() < 2 {
        return axum::response::Response::builder()
            .status(axum::http::StatusCode::BAD_REQUEST)
            .body(axum::body::Body::from("invalid logo path"))
            .unwrap();
    }
    let provider = parts[0];
    let ticker = parts[1];

    let size = q.size.unwrap_or(256);

    match provider {
        "logo.dev" => {
            let resolver = state.asset_profile_service.logo_resolver();
            match resolver.proxy_fetch(ticker, size).await {
                Ok(resp) => {
                    let mut builder = axum::response::Response::new(axum::body::Body::from(resp.body));
                    *builder.status_mut() = axum::http::StatusCode::from_u16(resp.status).unwrap_or(axum::http::StatusCode::OK);
                    let headers = builder.headers_mut();
                    headers.insert(header::CONTENT_TYPE, resp.content_type.parse().unwrap_or("image/png".parse().unwrap()));
                    headers.insert(header::CACHE_CONTROL, "max-age=86400, public".parse().unwrap());
                    builder
                }
                Err(_) => {
                    axum::response::Response::builder()
                        .status(axum::http::StatusCode::BAD_GATEWAY)
                        .body(axum::body::Body::from("logo proxy failed"))
                        .unwrap()
                }
            }
        }
        _ => {
            axum::response::Response::builder()
                .status(axum::http::StatusCode::NOT_FOUND)
                .body(axum::body::Body::from("unknown logo provider"))
                .unwrap()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::logo_resolver::LogoProxyResponse;

    #[test]
    fn test_path_parsing() {
        let rest = "logo.dev/AAPL";
        let parts: Vec<&str> = rest.splitn(2, '/').collect();
        assert_eq!(parts, vec!["logo.dev", "AAPL"]);

        let rest = "logo.dev/VOD.L";
        let parts: Vec<&str> = rest.splitn(2, '/').collect();
        assert_eq!(parts, vec!["logo.dev", "VOD.L"]);

        let rest = "logo.dev/BRK.B";
        let parts: Vec<&str> = rest.splitn(2, '/').collect();
        assert_eq!(parts, vec!["logo.dev", "BRK.B"]);

        let rest = "unknown/AAPL";
        let parts: Vec<&str> = rest.splitn(2, '/').collect();
        assert_eq!(parts[0], "unknown");
        assert_eq!(parts[1], "AAPL");
    }

    #[test]
    fn test_short_path_returns_none() {
        let rest = "no_slash_here";
        let parts: Vec<&str> = rest.splitn(2, '/').collect();
        assert_eq!(parts.len(), 1);
    }

    #[test]
    fn test_proxy_response_struct() {
        let resp = LogoProxyResponse {
            status: 200,
            body: vec![0u8; 64],
            content_type: "image/png".to_string(),
        };
        assert_eq!(resp.status, 200);
        assert_eq!(resp.content_type, "image/png");
    }
}
