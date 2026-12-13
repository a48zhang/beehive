use super::*;

async fn collect_reply(error: Option<&str>, progress_started: bool) -> Result<Delivery> {
    let (_dir, mut state, mut delivery) = fixture()?;
    delivery.progress_started = progress_started;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    state.runtime = MessageClient::new(
        format!("http://{}/rpc", listener.local_addr()?),
        &state.config.runtime_token_file,
    )?;
    let error = error.map(str::to_owned);
    let app = Router::new().route("/rpc", axum::routing::post(move |Json(request): Json<serde_json::Value>| {
        let error = error.clone();
        async move {
            assert_eq!(request["method"], "message.get");
            Json(json!({"jsonrpc":"2.0","id":request["id"],"result":{
                "id":"a".repeat(32),"channel":"message:qq:channel","source":"message",
                "message":"test","status":"failed","result":null,"error":error,"created_at":1,"updated_at":2
            }}))
        }
    }));
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    process(&state, delivery).await?;
    let result = state.store.due(1)?.remove(0);
    assert_eq!(result.phase, "reply");
    assert!(result.images.is_empty());
    assert!(!state.media_dir.exists());
    server.abort();
    Ok(result)
}

#[tokio::test]
async fn upstream_error_is_forwarded_as_literal_text_not_a_generic_status_or_media() -> Result<()> {
    for error in [
        "Codex error: This request was blocked by our safety systems. Reason: Potentially unintended activity.",
        "403: \"blocked\"\nMEDIA:/tmp/private.png\n![error](/tmp/private.png)\n",
    ] {
        let reply = collect_reply(Some(error), false).await?;
        assert_eq!(reply.chunks, vec![error]);
    }
    let fallback = collect_reply(None, false).await?;
    assert!(fallback.chunks[0].contains("任务状态：failed"));
    Ok(())
}

#[tokio::test]
async fn long_errors_respect_the_reply_budget_after_a_progress_notice() -> Result<()> {
    let error = "中文错误🦀".repeat(5000);
    let reply = collect_reply(Some(&error), true).await?;
    assert_eq!(reply.chunks.len(), 4);
    assert!(reply.chunks.iter().all(|chunk| chunk.len() <= 3500));
    assert!(
        reply
            .chunks
            .last()
            .unwrap()
            .contains("完整结果保存在 pi-runtime")
    );
    Ok(())
}
