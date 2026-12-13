//! Deterministic Pi RPC protocol peer used only by integration tests.
use serde_json::{Value, json};
use std::{
    io::{self, BufRead, Write},
    path::PathBuf,
    time::Duration,
};
fn emit(event: Value) {
    let mut out = io::stdout().lock();
    writeln!(out, "{event}").unwrap();
    out.flush().unwrap();
}
fn fresh(dir: &std::path::Path) -> PathBuf {
    // Like real Pi, the session file appears only on the first prompt.
    dir.join(format!("{}.jsonl", pi_runtime::store::id()))
}
const PROVIDER_BLOCK: &str = "Codex error: This request was blocked by our safety systems. Reason: Potentially unintended activity.";

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let dir = PathBuf::from(&args[args.iter().position(|a| a == "--session-dir").unwrap() + 1]);
    let mut session = fresh(&dir);
    let mut model = json!({"provider":"mock","id":"default"});
    for line in io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).unwrap();
        let id = request["id"].clone();
        let kind = request["type"].as_str().unwrap();
        let mut data = json!({});
        let mut success = true;
        let mut error = "mock rejection";
        match kind {
            "get_state" => {
                data = json!({"sessionFile":session.to_str().unwrap(),"sessionId":session.file_stem().unwrap().to_str().unwrap(),"isStreaming":false,"model":model})
            }
            "new_session" => {
                session = fresh(&dir);
                data = json!({"cancelled":false});
            }
            "switch_session" => {
                session = PathBuf::from(request["sessionPath"].as_str().unwrap());
                if !session.is_file() {
                    std::fs::write(&session, "0").unwrap();
                }
                let transcript = std::fs::read_to_string(&session).unwrap();
                for line in transcript.lines() {
                    if let Ok(entry) = serde_json::from_str::<Value>(line)
                        && entry["type"] == "model_change"
                    {
                        model = json!({"provider":entry["provider"],"id":entry["modelId"]});
                    }
                }
            }
            "get_entries" => {
                data = json!({"entries":[{"type":"model_change","id":"model-entry","parentId":null,"timestamp":"2026-12-02T00:00:00Z","provider":model["provider"],"modelId":model["id"]}]});
            }
            "get_available_models" => {
                data = json!({"models":[
                    {"provider":"mock","id":"default"}, {"provider":"other","id":"default"},
                    {"provider":"mock","id":"working"}, {"provider":"mock","id":"blocked"},
                    {"provider":"mock","id":"refused"}, {"provider":"mock","id":"family/model"}
                ]});
            }
            "set_model" => {
                if request["modelId"] == "refused" {
                    success = false;
                    error = PROVIDER_BLOCK;
                } else {
                    model = json!({"provider":request["provider"],"id":request["modelId"]});
                    data = model.clone();
                }
            }
            "compact" => {
                if model["id"] == "blocked" || request["customInstructions"] == "provider-block" {
                    success = false;
                    error = PROVIDER_BLOCK;
                } else {
                    data = json!({"tokensBefore":100,"estimatedTokensAfter":40});
                }
            }
            "prompt" => {
                let message = request["message"].as_str().unwrap();
                assert!(
                    !matches!(
                        message.split_whitespace().next(),
                        Some("/new" | "/model" | "/compact")
                    ),
                    "Native command incorrectly sent as a model prompt"
                );
                if message == "reject" {
                    success = false;
                } else if message == "/handled" {
                    data = json!({"disposition":"handled"});
                } else {
                    if message == "slow" {
                        std::thread::sleep(Duration::from_secs(60));
                    }
                    if message == "long" {
                        emit(
                            json!({"type":"tool_execution_start","toolName":"bash","args":{"command":"hidden"}}),
                        );
                        std::thread::sleep(Duration::from_secs(12));
                        emit(
                            json!({"type":"tool_execution_end","toolName":"bash","result":"hidden"}),
                        );
                    }
                    let reply = if message.starts_with("RUNTIME_PROGRESS_OBSERVER") {
                        assert!(args.iter().any(|a| a == "--no-tools"));
                        assert!(args.iter().any(|a| a == "--no-session"));
                        "工具仍在执行，主任务继续运行。".to_string()
                    } else if message == "startup-arguments" {
                        serde_json::to_string(&args[1..]).unwrap()
                    } else {
                        String::new()
                    };
                    let count = std::fs::read_to_string(&session)
                        .ok()
                        .and_then(|text| text.parse::<u32>().ok())
                        .unwrap_or(0)
                        + 1;
                    std::fs::write(&session, count.to_string()).unwrap();
                    emit(
                        json!({"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"discarded delta"}}),
                    );
                    if message == "dialog" {
                        emit(
                            json!({"type":"extension_ui_request","id":"dialog-id","method":"confirm","title":"Approve?"}),
                        );
                        // The test peer's main input loop accepts the cancellation below.
                    }
                    let provider_failure = model["id"] == "blocked"
                        || matches!(
                            message,
                            "provider-block" | "retry-error" | "error-no-detail"
                        );
                    if message == "retry-error" {
                        emit(
                            json!({"type":"auto_retry_end","success":false,"finalError":PROVIDER_BLOCK}),
                        );
                    }
                    // Deliberately emit the final event BEFORE prompt acknowledgement.
                    emit(
                        json!({"type":"message_end","message":{"role":"assistant","stopReason":if message == "error" || provider_failure {"error"} else {"stop"},"errorMessage":if message == "error-no-detail" {""} else if provider_failure {PROVIDER_BLOCK} else if message == "error" {"mock provider failure"} else {""},"content":[{"type":"text","text":if message == "error-no-detail" {PROVIDER_BLOCK.to_string()} else if reply.is_empty() {format!("{count}:{message}")} else {reply}} ]}}),
                    );
                    emit(json!({"type":"agent_end","willRetry":false}));
                    emit(json!({"type":"agent_settled","aborted":false}));
                    data = json!({"disposition":"started"});
                }
            }
            "extension_ui_response" => continue,
            _ => {}
        }
        emit(
            json!({"type":"response","command":kind,"id":id,"success":success,"data":data,"error":if success {""} else {error}}),
        );
    }
}
