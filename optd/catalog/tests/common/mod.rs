/// PostgreSQL integration is deliberately explicit and local-only, even if an
/// Actions invocation accidentally opts into ignored tests or supplies a URL.
pub fn postgres_url() -> String {
    assert!(
        std::env::var_os("GITHUB_ACTIONS").is_none(),
        "PostgreSQL integration must not run in GitHub Actions"
    );
    let url = std::env::var("OPTD_TEST_POSTGRES_URL").expect(
        "ignored PostgreSQL tests require OPTD_TEST_POSTGRES_URL for a disposable local database",
    );
    let options: sea_orm::sqlx::postgres::PgConnectOptions =
        url.parse().expect("valid PostgreSQL test URL");
    assert!(
        matches!(options.get_host(), "127.0.0.1" | "localhost" | "::1"),
        "PostgreSQL integration requires a loopback test database"
    );
    url
}
