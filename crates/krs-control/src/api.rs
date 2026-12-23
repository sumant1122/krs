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
use krs_core::{Deployment, Manifest, Pod, Service};
use krs_store::Store;
use serde::{Deserialize, Serialize};
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt;

use crate::agent_hub::AgentHub;
use crate::controller::reconcile_deployment;
use crate::scheduler::schedule_pending_once;

#[derive(Clone)]
pub struct ApiState {
    pub store: Store,
    pub hub: AgentHub,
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

#[derive(Deserialize)]
pub struct LogsQuery {
    #[serde(default = "default_tail")]
    pub tail: usize,
}

fn default_tail() -> usize {
    100
}

#[derive(Deserialize)]
pub struct ExecRequest {
    pub command: Vec<String>,
}

#[derive(Serialize)]
pub struct ExecApiResponse {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
}

pub fn build_router(store: Store, hub: AgentHub) -> Router {
    let state = ApiState { store, hub };
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/v1/nodes", get(list_nodes))
        .route("/v1/pods", get(list_pods).post(create_pod))
        .route("/v1/pods/:name", get(get_pod).delete(delete_pod))
        .route("/v1/pods/:name/logs", get(get_pod_logs))
        .route("/v1/pods/:name/exec", post(exec_pod))
        .route(
            "/v1/deployments",
            get(list_deployments).post(create_deployment),
        )
        .route(
            "/v1/deployments/:name",
            get(get_deployment).delete(delete_deployment),
        )
        .route("/v1/deployments/:name/scale", post(scale_deployment))
        .route("/v1/services", get(list_services).post(create_service))
        .route(
            "/v1/services/:name",
            get(get_service).delete(delete_service),
        )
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

async fn get_pod_logs(
    State(state): State<ApiState>,
    Path(name): Path<String>,
    Query(query): Query<LogsQuery>,
) -> Response {
    let Some(pod) = state.store.get_pod(&name) else {
        return (StatusCode::NOT_FOUND, format!("pod '{name}' not found")).into_response();
    };
    let Some(node_name) = pod.status.node_name else {
        return (
            StatusCode::BAD_REQUEST,
            format!("pod '{name}' is not scheduled to a node"),
        )
            .into_response();
    };

    match state.hub.request_logs(&node_name, name, query.tail).await {
        Ok(reply) => {
            if let Some(err) = reply.error {
                (StatusCode::BAD_GATEWAY, err).into_response()
            } else {
                (StatusCode::OK, reply.content).into_response()
            }
        }
        Err(e) => (StatusCode::BAD_GATEWAY, e).into_response(),
    }
}

async fn exec_pod(
    State(state): State<ApiState>,
    Path(name): Path<String>,
    Json(req): Json<ExecRequest>,
) -> Response {
    if req.command.is_empty() {
        return (StatusCode::BAD_REQUEST, "command must not be empty").into_response();
    }
    let Some(pod) = state.store.get_pod(&name) else {
        return (StatusCode::NOT_FOUND, format!("pod '{name}' not found")).into_response();
    };
    let Some(node_name) = pod.status.node_name else {
        return (
            StatusCode::BAD_REQUEST,
            format!("pod '{name}' is not scheduled to a node"),
        )
            .into_response();
    };

    match state.hub.request_exec(&node_name, name, req.command).await {
        Ok(reply) => {
            if let Some(err) = reply.error {
                (StatusCode::BAD_GATEWAY, err).into_response()
            } else {
                Json(ExecApiResponse {
                    exit_code: reply.exit_code,
                    stdout: reply.stdout,
                    stderr: reply.stderr,
                })
                .into_response()
            }
        }
        Err(e) => (StatusCode::BAD_GATEWAY, e).into_response(),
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

async fn list_services(State(state): State<ApiState>) -> impl IntoResponse {
    Json(state.store.list_services())
}

async fn get_service(State(state): State<ApiState>, Path(name): Path<String>) -> Response {
    match state.store.get_service(&name) {
        Some(svc) => Json(svc).into_response(),
        None => (StatusCode::NOT_FOUND, format!("service '{name}' not found")).into_response(),
    }
}

async fn create_service(State(state): State<ApiState>, Json(svc): Json<Service>) -> Response {
    match state.store.put_service(svc) {
        Ok(saved) => (StatusCode::CREATED, Json(saved)).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn delete_service(State(state): State<ApiState>, Path(name): Path<String>) -> Response {
    match state.store.delete_service(&name) {
        Ok(Some(svc)) => Json(svc).into_response(),
        Ok(None) => (StatusCode::NOT_FOUND, format!("service '{name}' not found")).into_response(),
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
        Manifest::Service {
            name,
            selector,
            port,
            target_port,
        } => {
            let svc = Service::new(name, selector, port, target_port);
            create_service(State(state), Json(svc)).await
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
