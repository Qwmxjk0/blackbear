use blackbear_connector_postgres::{PostgresConnectionConfig, PostgresConnector, PostgresTlsMode};
use blackbear_core_domain::{DatabaseEngine, DatabaseScope};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn verify_full_never_sends_startup_or_credentials_after_tls_refusal() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = [0; 8];
        stream.read_exact(&mut request).await.unwrap();
        assert_eq!(request, [0, 0, 0, 8, 4, 210, 22, 47]);
        stream.write_all(b"N").await.unwrap();
        let mut next = [0; 1];
        let received = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut next))
            .await
            .expect("client must close promptly")
            .unwrap();
        assert_eq!(
            received, 0,
            "TLS refusal must never trigger plaintext startup"
        );
    });
    let result = PostgresConnector::connect(
        DatabaseScope {
            project_id: "tls-policy".into(),
            environment: "test".into(),
            engine: DatabaseEngine::PostgreSql,
            instance_id: "tls-policy".into(),
            database_name: "fixture".into(),
        },
        PostgresConnectionConfig {
            host: "127.0.0.1".into(),
            port,
            database: "fixture".into(),
            username: "fixture".into(),
            password: "synthetic-secret".into(),
            tls_mode: PostgresTlsMode::VerifyFull,
            connect_timeout: Duration::from_secs(2),
        },
    )
    .await;
    assert!(
        result.is_err(),
        "verify-full must reject servers without TLS"
    );
    tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap();
}
