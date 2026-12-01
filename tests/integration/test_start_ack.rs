use crate::common::*;
use actix_web::{http::StatusCode, test};
use arcrun::{dtos::BasicTaskDto, handlers::AppState, models::StatusKind, workers};
use diesel_async::RunQueryDsl;
use serde_json::json;
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::watch,
};

fn start_worker(state: &AppState) -> (watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let (stop, rx) = watch::channel(false);
    let pool = state.pool.clone();
    let executor = state.action_executor.clone();
    let worker = tokio::spawn(async move {
        workers::start_loop(
            &executor,
            pool,
            Duration::from_secs(30),
            true,
            10,
            4,
            rx,
            workers::WorkerNudges::new(),
            Duration::from_secs(30),
        )
        .await;
    });
    (stop, worker)
}

macro_rules! patch {
    ($app:expr, $id:expr, $body:expr) => {
        test::call_service(
            &$app,
            test::TestRequest::patch()
                .uri(&format!("/task/{}", $id))
                .set_json($body)
                .to_request(),
        )
        .await
        .status()
    };
}

#[tokio::test]
async fn batch_default_and_overrides() {
    let (_db, state) = setup_test_app().await;
    let app = test_service!(state);
    for default in [true, false] {
        let inherited = task_json("a", "inherit", "ack");
        let mut explicit = task_json("b", "override", "ack");
        explicit["require_start_ack"] = json!(!default);
        let created: Vec<BasicTaskDto> = test::call_and_read_body_json(
            &app,
            test::TestRequest::post()
                .uri("/task")
                .set_json(json!({
                    "require_start_ack":default, "tasks":[inherited, explicit]
                }))
                .to_request(),
        )
        .await;
        for t in created {
            assert_eq!(
                get_task_ok(&app, t.id).await.require_start_ack,
                if t.name == "inherit" {
                    default
                } else {
                    !default
                }
            );
        }
    }
    let old = create_tasks_ok(&app, &[task_json("legacy", "legacy", "ack")]).await;
    assert!(!get_task_ok(&app, old[0].id).await.require_start_ack);
    assert_eq!(
        patch!(app, old[0].id, json!({"status":"Running"})),
        StatusCode::CONFLICT
    );
    assert_eq!(
        patch!(app, uuid::Uuid::new_v4(), json!({"status":"Running"})),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn callbacks_during_start_http() {
    let (_db, state) = setup_test_app().await;
    let app = test_service!(state);
    for (callback, response) in [
        ("Running", "200 OK"),
        ("Running", "500 Error"),
        ("Success", "200 OK"),
        ("Failure", "200 OK"),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/work", listener.local_addr().unwrap());
        let mut task = task_json("early", "early", "ack");
        task["on_start"]["params"]["url"] = json!(url);
        task["require_start_ack"] = json!(true);
        let id = create_tasks_ok(&app, &[task]).await[0].id;
        assert_eq!(
            patch!(app, id, json!({"status":"Running"})),
            StatusCode::CONFLICT
        );
        let (stop, worker) = start_worker(&state);
        let (mut stream, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut buf = Vec::new();
        while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
            assert!(stream.read_buf(&mut buf).await.unwrap() > 0);
        }
        assert!(
            String::from_utf8_lossy(&buf)
                .to_lowercase()
                .contains("x-task-start-ack-required: true\r\n")
        );
        assert_task_status(&app, id, StatusKind::Claimed, "HTTP still in flight").await;
        let mut body = json!({"status":callback});
        if callback == "Failure" {
            body["failure_reason"] = json!("receiver failed");
        }
        assert_eq!(patch!(app, id, &body), StatusCode::OK);
        let early = get_task_ok(&app, id).await;
        assert!(early.started_at.is_some());
        if callback == "Running" {
            assert_eq!(patch!(app, id, &body), StatusCode::OK);
        } else {
            assert_eq!(early.started_at, early.ended_at);
        }
        let cancel_action = webhook_action().to_string();
        stream
            .write_all(
                format!(
                    "HTTP/1.1 {response}\r\nContent-Length: {}\r\n\r\n{cancel_action}",
                    cancel_action.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        stop.send(true).unwrap();
        worker.await.unwrap();
        let after = get_task_ok(&app, id).await;
        assert_eq!(after.status, early.status);
        assert_eq!(after.started_at, early.started_at);
        if response == "200 OK" {
            assert!(
                after
                    .actions
                    .iter()
                    .any(|a| a.trigger == arcrun::models::TriggerKind::Cancel)
            );
        }
    }
}

#[tokio::test]
async fn durable_wait_ack_or_expiration() {
    let (_db, state) = setup_test_app().await;
    let app = test_service!(state);
    let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (url, _server) = spawn_webhook_server(hits.clone());
    let mut tasks = Vec::new();
    for name in ["ack", "expire", "stop", "cancel", "finish"] {
        let mut t = task_json(name, name, "ack");
        t["require_start_ack"] = json!(true);
        t["on_start"]["params"]["url"] = json!(url);
        t["rules"] = json!([{"type":"Concurency","max_concurency":5,
            "matcher":{"kind":"ack","status":"Running","fields":[]}}]);
        tasks.push(t);
    }
    let created = create_tasks_ok(&app, &tasks).await;
    let batch = created[0].batch_id.unwrap();
    let (stop, worker) = start_worker(&state);
    tokio::time::timeout(Duration::from_secs(8), async {
        for t in &created {
            while get_task_ok(&app, t.id).await.status != StatusKind::AwaitingStartAck {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    })
    .await
    .unwrap();
    stop.send(true).unwrap();
    worker.await.unwrap();
    let (stop, worker) = start_worker(&state);
    let stats: serde_json::Value = test::call_and_read_body_json(
        &app,
        test::TestRequest::get()
            .uri(&format!("/batch/{batch}"))
            .to_request(),
    )
    .await;
    assert_eq!(stats["status_counts"]["awaiting_start_ack"], 5);
    let mut conn = state.pool.get().await.unwrap();
    for t in &created {
        assert!(get_task_ok(&app, t.id).await.started_at.is_none());
        match t.name.as_str() {
            "ack" => {
                let (a, b) = tokio::join!(
                    async { patch!(app, t.id, json!({"status":"Running"})) },
                    async { patch!(app, t.id, json!({"status":"Running"})) }
                );
                assert_eq!((a, b), (StatusCode::OK, StatusCode::OK));
                let started = get_task_ok(&app, t.id).await.started_at;
                assert!(started.is_some());
                assert_eq!(
                    patch!(app, t.id, json!({"status":"Success"})),
                    StatusCode::OK
                );
                assert_eq!(get_task_ok(&app, t.id).await.started_at, started);
            }
            "expire" => {
                diesel::sql_query("UPDATE task SET start_ack_deadline = now() - interval '1 second' WHERE id = $1")
                    .bind::<diesel::sql_types::Uuid,_>(t.id).execute(&mut conn).await.unwrap();
                assert_eq!(patch!(app, t.id, json!({"new_success":1})), StatusCode::OK);
                assert_eq!(
                    patch!(app, t.id, json!({"status":"Running"})),
                    StatusCode::CONFLICT
                );
                assert_eq!(
                    patch!(app, t.id, json!({"status":"Success"})),
                    StatusCode::CONFLICT
                );
                let (shutdown, rx) = watch::channel(false);
                let timeout_worker = tokio::spawn(workers::timeout_loop(
                    state.pool.clone(),
                    Duration::from_millis(20),
                    Duration::from_secs(30),
                    true,
                    10,
                    rx,
                    workers::WorkerNudges::new(),
                ));
                tokio::time::timeout(Duration::from_secs(5), async {
                    while get_task_ok(&app, t.id).await.status != StatusKind::Failure {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
                shutdown.send(true).unwrap();
                timeout_worker.await.unwrap();
                assert!(
                    !arcrun::db_operation::timeout_task_and_propagate(&mut conn, t.id, true)
                        .await
                        .unwrap()
                );
                let expired = get_task_ok(&app, t.id).await;
                assert_eq!(expired.failure_reason.as_deref(), Some("Start ACK timeout"));
                assert!(expired.started_at.is_none());
            }
            "finish" => {
                assert_eq!(
                    patch!(app, t.id, json!({"status":"Success"})),
                    StatusCode::OK
                );
                let done = get_task_ok(&app, t.id).await;
                assert!(done.ended_at.is_some());
                assert_eq!(done.started_at, done.ended_at);
            }
            "cancel" => {
                let (cancel, ack) = tokio::join!(
                    test::call_service(
                        &app,
                        test::TestRequest::delete()
                            .uri(&format!("/task/{}", t.id))
                            .to_request()
                    ),
                    async { patch!(app, t.id, json!({"status":"Running"})) }
                );
                assert!(cancel.status().is_success());
                assert!(matches!(ack, StatusCode::OK | StatusCode::CONFLICT));
            }
            _ => continue,
        }
        assert_eq!(
            patch!(app, t.id, json!({"status":"Running"})),
            StatusCode::CONFLICT
        );
    }
    let stopped: serde_json::Value = test::call_and_read_body_json(
        &app,
        test::TestRequest::delete()
            .uri(&format!("/batch/{batch}"))
            .to_request(),
    )
    .await;
    assert_eq!(stopped["canceled_awaiting_start_ack"], 1);
    assert_eq!(stopped["already_terminal"], 4);
    stop.send(true).unwrap();
    worker.await.unwrap();
    assert_eq!(
        std::sync::atomic::AtomicUsize::load(&hits, std::sync::atomic::Ordering::SeqCst),
        5
    );
    let released = diesel::sql_query("SELECT 1 FROM rule_slot WHERE used = 0")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(released, 1);
    let ends = diesel::sql_query("SELECT 1 FROM webhook_outbox WHERE trigger = 'end'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(ends, 3);
    let cancels = diesel::sql_query("SELECT 1 FROM webhook_outbox WHERE trigger = 'cancel'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(cancels, 2);

    drain_outbox(&state).await;
    assert_eq!(
        arcrun::db_operation::cleanup_old_terminal_tasks(&mut conn, 0, 10)
            .await
            .unwrap(),
        5
    );
    let archived = get_task_ok(&app, created[0].id).await;
    assert!(archived.require_start_ack);
    assert_eq!(
        patch!(app, archived.id, json!({"status":"Running"})),
        StatusCode::CONFLICT
    );
}
