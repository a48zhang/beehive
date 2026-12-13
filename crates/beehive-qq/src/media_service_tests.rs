use super::*;
use crate::config::Credentials;
use axum::routing::post;

#[tokio::test]
async fn image_reply_persists_progress_and_cleans_only_after_final_ack() -> Result<()> {
    let (dir, mut state, initial) = fixture()?;
    let source = dir.path().join("original.png");
    std::fs::write(&source, b"\x89PNG\r\n\x1a\nimage fixture")?;
    let reply = format!("配对码：test\n![qr]({})", source.display());
    let sends = Arc::new(Mutex::new(Vec::<serde_json::Value>::new()));
    let captured = sends.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", listener.local_addr()?);
    let app = Router::new()
        .route(
            "/rpc",
            post(move |Json(request): Json<serde_json::Value>| {
                let reply = reply.clone();
                async move {
                    Json(json!({"jsonrpc":"2.0","id":request["id"],"result":{
                        "id":"a".repeat(32),"session_id":"qq:channel","source":"message",
                        "message":{"text":"send image"},"state":"completed","result":{"text":reply},
                        "error":null,"created_at":1,"updated_at":2
                    }}))
                }
            }),
        )
        .route(
            "/token",
            post(|| async { Json(json!({"access_token":"fake-token","expires_in":7200})) }),
        )
        .route(
            "/v2/users/allowed/files",
            post(|| async { Json(json!({"file_info":"fresh-image-info"})) }),
        )
        .route(
            "/v2/users/allowed/messages",
            post(move |Json(body): Json<serde_json::Value>| {
                let captured = captured.clone();
                async move {
                    captured.lock().unwrap().push(body);
                    Json(json!({"id":"sent"}))
                }
            }),
        );
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    state.runtime = MessageClient::new(format!("{base}/rpc"), &state.config.runtime_token_file)?;
    state.api = Api::for_test(
        Credentials {
            app_id: "123".into(),
            client_secret: "fake-secret".into(),
        },
        base,
    )?;
    process(&state, initial).await?;
    // Reload persisted media references as a service restart would.
    let reopened = Store::open(&dir.path().join("qq.db"))?;
    let mut delivery = reopened.due(1)?.remove(0);
    assert_eq!(delivery.images.len(), 1);
    assert_eq!(delivery.chunks.len(), 2);
    let image_path = delivery.images[&1].path.clone();
    assert!(image_path.exists());
    process(&state, delivery).await?; // text ACK advances the same cursor
    let db = rusqlite::Connection::open(dir.path().join("qq.db"))?;
    let raw: String = db.query_row("SELECT payload FROM deliveries", [], |r| r.get(0))?;
    delivery = serde_json::from_str(&raw)?;
    assert_eq!(delivery.sent, 1);
    assert_eq!(delivery.phase, "reply");
    assert!(image_path.exists());
    process(&state, delivery).await?;
    assert!(!image_path.exists());
    assert!(source.exists());
    let summaries = state.store.summaries()?;
    assert_eq!(summaries[0]["phase"], "delivered");
    assert_eq!(summaries[0]["sent_images"], 1);
    let bodies = sends.lock().unwrap();
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0]["msg_type"], 0);
    assert_eq!(bodies[0]["msg_seq"], 1);
    assert_eq!(bodies[1]["msg_type"], 7);
    assert_eq!(bodies[1]["msg_seq"], 2);
    assert_eq!(bodies[1]["media"]["file_info"], "fresh-image-info");
    server.abort();
    Ok(())
}
