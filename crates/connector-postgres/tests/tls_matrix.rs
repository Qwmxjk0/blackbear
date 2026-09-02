use blackbear_connector_postgres::{PostgresConnectionConfig, PostgresConnector, PostgresTlsMode};
use blackbear_connector_sdk::Connector;
use blackbear_core_domain::{DatabaseEngine, DatabaseScope};
use std::{env, time::Duration};

#[tokio::test]
#[ignore = "requires the disposable PostgreSQL TLS fixture"]
async fn production_tls_validates_certificate_and_hostname() {
    let expected = env::var("BLACKBEAR_TLS_EXPECT_SUCCESS").unwrap() == "true";
    let result = PostgresConnector::connect(
        DatabaseScope {
            project_id: "tls-matrix".into(),
            environment: "test".into(),
            engine: DatabaseEngine::PostgreSql,
            instance_id: "tls-fixture".into(),
            database_name: "blackbear_test".into(),
        },
        PostgresConnectionConfig {
            host: env::var("BLACKBEAR_TLS_HOST").unwrap(),
            port: env::var("BLACKBEAR_POSTGRES_PORT")
                .unwrap()
                .parse()
                .unwrap(),
            database: "blackbear_test".into(),
            username: "blackbear_collector".into(),
            password: "blackbear-collector-test".into(),
            tls_mode: PostgresTlsMode::VerifyFull,
            connect_timeout: Duration::from_secs(3),
        },
    )
    .await;
    if expected {
        result
            .expect("trusted certificate and matching hostname must connect")
            .discover()
            .await
            .expect("production TLS session must perform bounded read-only discovery");
    } else {
        assert!(
            result.is_err(),
            "invalid TLS must never create a usable connection"
        );
    }
}
