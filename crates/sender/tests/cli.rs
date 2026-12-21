//! Exercise startup argument handling without credentials, sockets or PostgreSQL.
use std::process;

/// Isolate argument parsing from the developer's credentials and local configuration.
fn sender() -> process::Command {
    let mut command = process::Command::new(env!("CARGO_BIN_EXE_transaction-sender"));
    command.env_clear();
    command
}

/// Help must be usable before setup and must never print the configured database URL.
#[test]
fn usage_and_version_work_without_service_configuration() -> eyre::Result<()> {
    let help = sender()
        .env("DATABASE_URL", "private-fixture-url")
        .arg("--help")
        .output()?;
    assert!(help.status.success());
    let usage = String::from_utf8(help.stdout)?;
    for expected in [
        "--listen",
        "127.0.0.1:8080",
        "SENDER_LISTEN",
        "SENDER_NETWORKS",
        "--database-url",
        "DATABASE_URL",
    ] {
        assert!(usage.contains(expected), "{usage}");
    }
    assert!(!usage.contains("private-fixture-url"));

    let version = sender().arg("--version").output()?;
    assert!(version.status.success());
    assert_eq!(
        String::from_utf8(version.stdout)?.trim(),
        concat!("transaction-sender ", env!("CARGO_PKG_VERSION"))
    );

    let unknown = sender().args(["--private-key", "fixture"]).output()?;
    assert_eq!(unknown.status.code(), Some(2));
    assert!(String::from_utf8(unknown.stderr)?.contains("unexpected argument"));
    Ok(())
}

/// An explicit listener overrides the environment but must still keep the API on loopback.
#[test]
fn listener_precedence_and_loopback_guard_apply_before_service_startup() -> eyre::Result<()> {
    let mut from_env = sender();
    from_env
        .env("DATABASE_URL", "postgres:///fixture")
        .env("SENDER_LISTEN", "0.0.0.0:9000");
    let rejected = from_env.output()?;
    assert_eq!(rejected.status.code(), Some(2));
    assert!(String::from_utf8(rejected.stderr)?.contains("trusted solver API requires loopback"));

    let accepted = from_env.args(["--listen", "[::1]:9090"]).output()?;
    assert_eq!(accepted.status.code(), Some(1));
    assert!(String::from_utf8(accepted.stderr)?.contains("SENDER_NETWORKS required"));

    let rejected = sender()
        .env("SENDER_LISTEN", "127.0.0.1:8080")
        .args(["--listen", "[::]:9090"])
        .output()?;
    assert_eq!(rejected.status.code(), Some(2));
    assert!(String::from_utf8(rejected.stderr)?.contains("trusted solver API requires loopback"));
    Ok(())
}

/// A CLI database URL must satisfy clap even when network configuration is still missing.
#[test]
fn database_url_can_be_supplied_without_an_environment_variable() -> eyre::Result<()> {
    let missing = sender().output()?;
    assert_eq!(missing.status.code(), Some(2));
    assert!(String::from_utf8(missing.stderr)?.contains("--database-url <URL>"));

    let configured = sender()
        .args(["--database-url", "postgres:///fixture"])
        .output()?;
    assert_eq!(configured.status.code(), Some(1));
    assert!(String::from_utf8(configured.stderr)?.contains("SENDER_NETWORKS required"));
    Ok(())
}
