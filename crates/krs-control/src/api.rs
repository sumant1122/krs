use std::convert::Infallible;

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse, Response,
    },
    routing::{get, post},
    Json, Router,
};
use futures_util::stream::{self, Stream};
use krs_core::{Deployment, Manifest, Pod};
use krs_store::Store;
use serde::Deserialize;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt;

use crate::controller::reconcile_deployment;
use crate::scheduler::schedule_pending_once;

#[derive(Clone)]
pub struct ApiState {
    pub store: Store,
}

#[derive(Deserialize)]
pub struct ScaleRequest {
    pub replicas: u32,
}

#[derive(Deserialize)]
pub struct WatchQuery {
    #[serde(default)]
    pub since: u64,
}

pub fn build_router(store: Store) -> Router {
    let state = ApiState { store };
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/v1/nodes", get(list_nodes))
        .route("/v1/pods", get(list_pods).post(create_pod))
        .route("/v1/pods/:name", get(get_pod).delete(delete_pod))
        .route("/v1/deployments", get(list_deployments).post(create_deployment))
        .route(
            "/v1/deployments/:name",
            get(get_deployment).delete(delete_deployment),
        )
        .route("/v1/deployments/:name/scale", post(scale_deployment))
        .route("/v1/apply", post(apply_manifest))
        .route("/v1/watch", get(watch_events))
        .with_state(state)
}

async fn list_nodes(State(state): State<ApiState>) -> impl IntoResponse {
    Json(state.store.list_nodes())
}

async fn list_pods(State(state): State<ApiState>) -> impl IntoResponse {
    Json(state.store.list_pods())
}

async fn get_pod(State(state): State<ApiState>, Path(name): Path<String>) -> Response {
    match state.store.get_pod(&name) {
        Some(pod) => Json(pod).into_response(),
        None => (StatusCode::NOT_FOUND, format!("pod '{name}' not found")).into_response(),
    }
}

async fn create_pod(State(state): State<ApiState>, Json(pod): Json<Pod>) -> Response {
    match state.store.put_pod(pod) {
        Ok(saved) => {
            let _ = schedule_pending_once(&state.store);
            let latest = state.store.get_pod(&saved.meta.name).unwrap_or(saved);
            (StatusCode::CREATED, Json(latest)).into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn delete_pod(State(state): State<ApiState>, Path(name): Path<String>) -> Response {
    match state.store.delete_pod(&name) {
        Ok(Some(pod)) => Json(pod).into_response(),
        Ok(None) => (StatusCode::NOT_FOUND, format!("pod '{name}' not found")).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn list_deployments(State(state): State<ApiState>) -> impl IntoResponse {
    Json(state.store.list_deployments())
}

async fn get_deployment(State(state): State<ApiState>, Path(name): Path<String>) -> Response {
    match state.store.get_deployment(&name) {
        Some(dep) => Json(dep).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            format!("deployment '{name}' not found"),
        )
            .into_response(),
    }
}

async fn create_deployment(
    State(state): State<ApiState>,
    Json(dep): Json<Deployment>,
) -> Response {
    match state.store.put_deployment(dep) {
        Ok(saved) => {
            reconcile_deployment(&state.store, &saved.meta.name);
            let _ = schedule_pending_once(&state.store);
            let latest = state
                .store
                .get_deployment(&saved.meta.name)
                .unwrap_or(saved);
            (StatusCode::CREATED, Json(latest)).into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn scale_deployment(
    State(state): State<ApiState>,
    Path(name): Path<String>,
    Json(req): Json<ScaleRequest>,
) -> Response {
    match state.store.update_deployment(&name, |d| {
        d.replicas = req.replicas;
        true
    }) {
        Ok(Some(updated)) => {
            reconcile_deployment(&state.store, &updated.meta.name);
            let _ = schedule_pending_once(&state.store);
            let latest = state
                .store
                .get_deployment(&updated.meta.name)
                .unwrap_or(updated);
            Json(latest).into_response()
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            format!("deployment '{name}' not found"),
        )
            .into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn delete_deployment(State(state): State<ApiState>, Path(name): Path<String>) -> Response {
    match state.store.delete_deployment(&name) {
        Ok(Some(dep)) => {
            reconcile_deployment(&state.store, &name);
            Json(dep).into_response()
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            format!("deployment '{name}' not found"),
        )
            .into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn apply_manifest(State(state): State<ApiState>, Json(manifest): Json<Manifest>) -> Response {
    match manifest {
        Manifest::Pod { name, labels, spec } => {
            let mut pod = Pod::new(name, spec);
            pod.meta.labels = labels;
            create_pod(State(state), Json(pod)).await
        }
        Manifest::Deployment {
            name,
            labels,
            replicas,
            template,
        } => {
            let mut dep = Deployment::new(name, replicas, template);
            dep.meta.labels = labels;
            create_deployment(State(state), Json(dep)).await
        }
    }
}

async fn watch_events(
    State(state): State<ApiState>,
    Query(query): Query<WatchQuery>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let (replay, rx) = state.store.watch_from(query.since);

    let replay_stream = stream::iter(replay.into_iter().map(|ev| {
        let data = serde_json::to_string(&ev).unwrap_or_default();
        Ok(Event::default().data(data))
    }));

    let live_stream = BroadcastStream::new(rx).filter_map(|item| match item {
        Ok(ev) => {
            let data = serde_json::to_string(&ev).ok()?;
            Some(Ok(Event::default().data(data)))
        }
        Err(_) => None,
    });

    let combined = replay_stream.chain(live_stream);
    Sse::new(combined).keep_alive(KeepAlive::default())
}
