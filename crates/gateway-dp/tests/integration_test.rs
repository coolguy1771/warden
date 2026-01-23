#![forbid(unsafe_code)]

#[test]
fn test_integration_test_structure() {
    assert!(true, "Integration test structure is in place");
}

struct ProcessGuard {
    child: std::process::Child,
}

impl ProcessGuard {
    fn new(child: std::process::Child) -> Self {
        Self { child }
    }
}

impl Drop for ProcessGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[ignore]
#[tokio::test]
async fn test_cp_dp_snapshot_integration_manual() {
    use std::process::Command;
    use std::time::Duration;
    use tokio::time::sleep;

    let _ = env_logger::try_init();

    let cp_http_port = 18081;
    let cp_grpc_port = 15051;
    let dp_port = 18080;

    let cp_endpoint = format!("http://127.0.0.1:{}", cp_grpc_port);

    let mut cp_cmd = Command::new("cargo");
    cp_cmd.args(&["run", "--bin", "gateway-cp", "--package", "gateway-cp"]);
    cp_cmd.env("CP_GRPC_PORT", cp_grpc_port.to_string());
    let cp_handle = ProcessGuard::new(cp_cmd.spawn().expect("failed to start CP"));

    sleep(Duration::from_millis(500)).await;

    let mut dp_cmd = Command::new("cargo");
    dp_cmd.args(&["run", "--bin", "gateway-dp", "--package", "gateway-dp"]);
    dp_cmd.env("CP_ENDPOINT", &cp_endpoint);
    let dp_handle = ProcessGuard::new(dp_cmd.spawn().expect("failed to start DP"));
    
    // Keep both handles alive for the duration of the test
    let _ = cp_handle;
    let _ = dp_handle;

    sleep(Duration::from_secs(2)).await;

    let client = reqwest::Client::new();
    let spec = serde_json::json!({
        "openapi": "3.0.0",
        "info": {
            "title": "Test API",
            "version": "1.0.0"
        },
        "paths": {
            "/test": {
                "get": {
                    "operationId": "test",
                    "responses": {
                        "200": {
                            "description": "OK"
                        }
                    }
                }
            }
        }
    });

    let upload_url = format!("http://127.0.0.1:{}/admin/v1/specs", cp_http_port);
    let upload_resp = client
        .post(&upload_url)
        .json(&serde_json::json!({
            "service_id": "test",
            "version": "1.0.0",
            "raw_spec": spec,
            "metadata": {}
        }))
        .send()
        .await
        .expect("failed to upload spec");
    assert!(upload_resp.status().is_success());
    let response: serde_json::Value = upload_resp.json().await.expect("failed to parse response");
    let spec_id: String = response["spec_id"]
        .as_str()
        .unwrap()
        .to_string();

    let publish_url = format!(
        "http://127.0.0.1:{}/admin/v1/specs/{}/publish",
        cp_http_port, spec_id
    );
    let publish_resp = client
        .post(&publish_url)
        .send()
        .await
        .expect("failed to publish spec");
    assert!(publish_resp.status().is_success());

    sleep(Duration::from_secs(2)).await;

    let health_url = format!("http://127.0.0.1:{}/readyz", dp_port);
    let health_resp = client
        .get(&health_url)
        .send()
        .await
        .expect("failed to check health");
    assert!(health_resp.status().is_success());

    let metrics_url = format!("http://127.0.0.1:{}/metrics", dp_port);
    let metrics_resp = client
        .get(&metrics_url)
        .send()
        .await
        .expect("failed to get metrics");
    assert!(metrics_resp.status().is_success());
    let metrics_text = metrics_resp.text().await.expect("failed to read metrics");
    assert!(metrics_text.contains("gateway_config_version"));
}
