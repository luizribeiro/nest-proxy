//! Transparent v3↔v7 proxy between an original Nest Learning Thermostat
//! (Gen 2, firmware 4.3.3) and the NoLongerEvil self-hosted server.
//!
//! See `transforms.rs` for the wire-protocol munging and `state.rs` for the
//! per-bucket revision tracking that makes the long-poll subscribe work.

mod logging;
mod proxy;
mod state;
mod transforms;

use axum::{routing::any, Router};
use std::time::Duration;
use tracing::info;

use crate::proxy::AppState;
use crate::transforms::TransformMode;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,nest_proxy=trace".into()),
        )
        .with_target(false)
        .init();

    let upstream =
        std::env::var("UPSTREAM").unwrap_or_else(|_| "http://10.1.1.199:8001".to_string());
    let bind = std::env::var("BIND").unwrap_or_else(|_| "0.0.0.0:8000".to_string());
    let transform = TransformMode::from_env();
    info!("nest-proxy starting; upstream={upstream}, bind={bind}, transform={transform:?}");

    let state = AppState {
        upstream,
        client: reqwest::Client::builder()
            .timeout(Duration::from_secs(600))
            .build()
            .expect("build reqwest client"),
        transform,
        bucket_state: state::new(),
    };

    let app = Router::new()
        .fallback(any(proxy::handler))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&bind).await.unwrap();
    info!("listening on {bind}");
    axum::serve(listener, app).await.unwrap();
}
