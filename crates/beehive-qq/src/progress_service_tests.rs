use super::*;
use crate::config::Credentials;
use axum::{http::StatusCode, routing::post};
use std::sync::atomic::{AtomicBool, Ordering};

#[tokio::test]
async fn progress_is_sent_once_and_final_reply_survives_uncertain_progress() -> Result<()> {
    for uncertain in [false, true] {
        let (dir, mut state, initial) = fixture()?;
        let completed = Arc::new(AtomicBool::new(false));
        let flag = completed.clone();
        let sends = Arc::new(Mutex::new(Vec::<serde_json::Value>::new()));
        let captured = sends.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let app=Router::new()
            .route("/rpc",post(move |Json(request):Json<serde_json::Value>|{
                let flag=flag.clone();async move {Json(json!({"jsonrpc":"2.0","id":request["id"],"result":{
                    "id":"a".repeat(32),"session_id":"qq:channel","source":"message","message":{"text":"long task"},
                    "state":if flag.load(Ordering::SeqCst){"completed"}else{"running"},
                    "progress":"进度检查：正在编译，主任务继续运行。","result":{"text":"编译完成"},"error":null,"created_at":1,"updated_at":2
                }}))}
            }))
            .route("/token",post(||async {Json(json!({"access_token":"fake-token","expires_in":7200}))}))
            .route("/v2/users/allowed/messages",post(move |Json(body):Json<serde_json::Value>|{
                let captured=captured.clone();async move {
                    let first=body["msg_seq"]==1;
                    captured.lock().unwrap().push(body);
                    if uncertain && first {(StatusCode::INTERNAL_SERVER_ERROR,Json(json!({"code":500})))}
                    else {(StatusCode::OK,Json(json!({"id":"sent"})))}
                }
            }));
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        state.runtime =
            MessageClient::new(format!("{base}/rpc"), &state.config.runtime_token_file)?;
        state.api = Api::for_test(
            Credentials {
                app_id: "123".into(),
                client_secret: "fake".into(),
            },
            base,
        )?;
        let reload = || -> Result<Delivery> {
            let db = rusqlite::Connection::open(dir.path().join("qq.db"))?;
            let raw: String = db.query_row("SELECT payload FROM deliveries", [], |r| r.get(0))?;
            Ok(serde_json::from_str(&raw)?)
        };
        process(&state, initial).await?;
        assert_eq!(reload()?.phase, "submitted");
        assert!(reload()?.progress_started);
        assert_eq!(reload()?.progress_sent, !uncertain);
        process(&state, reload()?).await?;
        assert_eq!(sends.lock().unwrap().len(), 1); // No repeated progress on every poll/restart.
        completed.store(true, Ordering::SeqCst);
        process(&state, reload()?).await?;
        process(&state, reload()?).await?;
        assert_eq!(reload()?.phase, "delivered");
        let bodies = sends.lock().unwrap();
        assert_eq!(bodies.len(), 2);
        assert_eq!(bodies[0]["msg_seq"], 1);
        assert_eq!(bodies[1]["msg_seq"], 2);
        assert_eq!(bodies[1]["content"], "编译完成");
        server.abort();
    }
    Ok(())
}
