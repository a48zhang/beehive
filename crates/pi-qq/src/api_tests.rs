use super::*;
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    routing::post,
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

const PNG: &[u8] = b"\x89PNG\r\n\x1a\nimage fixture";
const SCRIPT: &[u8] = b"echo example\n";
struct Mock {
    tokens: AtomicUsize,
    uploads: AtomicUsize,
    reject_first_upload: bool,
    upload_status: u16,
    send_status: u16,
    sends: Mutex<Vec<Value>>,
    kinds: Mutex<Vec<String>>,
}
async fn token(State(mock): State<Arc<Mock>>) -> Json<Value> {
    let n = mock.tokens.fetch_add(1, Ordering::SeqCst) + 1;
    Json(json!({"access_token":format!("token-{n}"),"expires_in":7200}))
}
async fn upload(
    State(mock): State<Arc<Mock>>,
    Path((kind, target)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> (StatusCode, Json<Value>) {
    assert_eq!(target, "target");
    assert_eq!(
        headers["content-length"]
            .to_str()
            .unwrap()
            .parse::<usize>()
            .unwrap(),
        body.len()
    );
    let content_type = headers["content-type"].to_str().unwrap();
    if content_type == "application/json" {
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["file_type"], 1);
        assert_eq!(body["srv_send_msg"], false);
        assert_eq!(body["file_data"], STANDARD.encode(PNG));
        assert_eq!(body["file_name"], "image.png");
    } else {
        let boundary = content_type
            .strip_prefix("multipart/form-data; boundary=")
            .unwrap();
        let field = |name: &str| {
            let text = std::str::from_utf8(&body).unwrap();
            let marker = format!("name=\"{name}\"\r\n\r\n");
            let start = text.split_once(&marker).unwrap().1;
            start.split_once(&format!("\r\n--{boundary}")).unwrap().0
        };
        assert_eq!(field("file_type"), "4");
        assert_eq!(field("srv_send_msg"), "false");
        assert_eq!(field("file_name"), "audit.sh");
        assert_eq!(
            STANDARD.decode(field("file_data")).unwrap(),
            SCRIPT.repeat(5501)
        );
    }
    assert!(!std::str::from_utf8(&body).unwrap().contains("/tmp/"));
    mock.kinds.lock().unwrap().push(kind);
    let n = mock.uploads.fetch_add(1, Ordering::SeqCst) + 1;
    if mock.reject_first_upload && n == 1 {
        return (StatusCode::UNAUTHORIZED, Json(json!({"code":401})));
    }
    if mock.upload_status != 200 {
        return (
            StatusCode::from_u16(mock.upload_status).unwrap(),
            Json(json!({"code":40011021})),
        );
    }
    (
        StatusCode::OK,
        Json(json!({"data":{"file_info":format!("fresh-file-{n}"),"ttl":86400}})),
    )
}
async fn send(State(mock): State<Arc<Mock>>, Json(body): Json<Value>) -> (StatusCode, Json<Value>) {
    assert_eq!(body["msg_type"], 7);
    assert_eq!(body["msg_id"], "message");
    assert_eq!(body["msg_seq"], 1);
    assert!(
        body["media"]["file_info"]
            .as_str()
            .unwrap()
            .starts_with("fresh-file-")
    );
    assert!(body.get("markdown").is_none());
    mock.sends.lock().unwrap().push(body);
    (
        StatusCode::from_u16(mock.send_status).unwrap(),
        Json(json!({"id":"sent-media"})),
    )
}
async fn fixture(
    kind: &str,
    first_401: bool,
    upload_status: u16,
    send_status: u16,
) -> Result<(
    tempfile::TempDir,
    Api,
    Delivery,
    Arc<Mock>,
    tokio::task::JoinHandle<()>,
)> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("original.png");
    std::fs::write(&path, PNG)?;
    let (chunks, images) = crate::media::prepare(
        &format!("![qr]({})", path.display()),
        &dir.path().join("spool"),
    )
    .await;
    let delivery = Delivery {
        event: crate::protocol::Inbound {
            key: "qq:key".into(),
            channel: "qq:channel".into(),
            kind: kind.into(),
            target: "target".into(),
            user: "allowed".into(),
            message_id: "message".into(),
            text: "send image".into(),
            timestamp: 0,
        },
        task_id: None,
        phase: "reply".into(),
        chunks,
        images,
        sent: 0,
        progress_started: false,
        progress_sent: false,
        attempts: 0,
        next_attempt: 0,
        last_error: None,
    };
    let mock = Arc::new(Mock {
        tokens: AtomicUsize::new(0),
        uploads: AtomicUsize::new(0),
        reject_first_upload: first_401,
        upload_status,
        send_status,
        sends: Mutex::new(vec![]),
        kinds: Mutex::new(vec![]),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", listener.local_addr()?);
    let router = Router::new()
        .route("/token", post(token))
        .route("/v2/{kind}/{target}/files", post(upload))
        .route("/v2/{kind}/{target}/messages", post(send))
        .with_state(mock.clone());
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let api = Api::build(
        Credentials {
            app_id: "123".into(),
            client_secret: "fake".into(),
        },
        base.clone(),
        format!("{base}/token"),
        true,
    )?;
    Ok((dir, api, delivery, mock, server))
}

#[tokio::test]
async fn uploads_local_images_then_sends_rich_media_for_c2c_and_group() -> Result<()> {
    for (kind, endpoint) in [("c2c", "users"), ("group", "groups")] {
        let (_dir, api, delivery, mock, server) = fixture(kind, true, 200, 200).await?;
        api.send(&delivery, true).await?;
        assert_eq!(mock.tokens.load(Ordering::SeqCst), 2);
        assert_eq!(mock.uploads.load(Ordering::SeqCst), 2);
        assert_eq!(mock.kinds.lock().unwrap().as_slice(), [endpoint, endpoint]);
        assert_eq!(
            mock.sends.lock().unwrap()[0]["media"]["file_info"],
            "fresh-file-2"
        );
        server.abort();
    }
    Ok(())
}

#[tokio::test]
async fn uploads_general_files_with_original_basename_for_c2c_and_group() -> Result<()> {
    for (kind, endpoint) in [("c2c", "users"), ("group", "groups")] {
        let (dir, api, mut delivery, mock, server) = fixture(kind, false, 200, 200).await?;
        let path = dir.path().join("audit.sh");
        std::fs::write(&path, SCRIPT.repeat(5501))?;
        (delivery.chunks, delivery.images) = crate::media::prepare(
            &format!("MEDIA:{}", path.display()),
            &dir.path().join("spool"),
        )
        .await;
        api.send(&delivery, false).await?;
        assert_eq!(mock.kinds.lock().unwrap().as_slice(), [endpoint]);
        assert_eq!(
            mock.sends.lock().unwrap()[0]["media"]["file_info"],
            "fresh-file-1"
        );
        server.abort();
    }
    Ok(())
}

#[tokio::test]
async fn media_upload_failure_does_not_send_and_visible_send_5xx_is_uncertain() -> Result<()> {
    for (upload_status, send_status) in [(500, 200), (400, 200), (200, 500)] {
        let (_dir, api, delivery, mock, server) =
            fixture("c2c", false, upload_status, send_status).await?;
        let error = api.send(&delivery, false).await.unwrap_err();
        if upload_status == 500 {
            assert!(matches!(error, ApiError::Retryable));
        } else if upload_status == 400 {
            assert!(matches!(error, ApiError::Rejected { code: 40011021, .. }));
        } else {
            assert!(matches!(error, ApiError::Uncertain));
        }
        assert_eq!(
            mock.sends.lock().unwrap().len(),
            usize::from(upload_status == 200)
        );
        server.abort();
    }
    Ok(())
}

#[tokio::test]
async fn each_attempt_gets_fresh_file_info_and_missing_attachment_fails() -> Result<()> {
    let (_dir, api, delivery, mock, server) = fixture("c2c", false, 200, 200).await?;
    api.send(&delivery, false).await?;
    api.send(&delivery, false).await?;
    assert_eq!(mock.uploads.load(Ordering::SeqCst), 2);
    assert_eq!(
        mock.sends.lock().unwrap()[1]["media"]["file_info"],
        "fresh-file-2"
    );
    std::fs::remove_file(&delivery.images[&0].path)?;
    assert!(matches!(
        api.send(&delivery, false).await,
        Err(ApiError::InvalidMedia)
    ));
    assert_eq!(mock.uploads.load(Ordering::SeqCst), 2);
    let mut legacy = serde_json::to_value(&delivery)?;
    legacy.as_object_mut().unwrap().remove("images");
    assert!(
        serde_json::from_value::<Delivery>(legacy)?
            .images
            .is_empty()
    );
    server.abort();
    Ok(())
}
