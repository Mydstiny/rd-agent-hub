// Hub uses a WAL writer and a secondary reader. Keep the bundled engine on the
// SQLite release line containing the upstream WAL-reset correction.
#[test]
fn linked_sqlite_includes_wal_reset_fix() {
    let db = rusqlite::Connection::open_in_memory().unwrap();
    let version: String = db
        .query_row("SELECT sqlite_version()", [], |row| row.get(0))
        .unwrap();
    assert!(rusqlite::version_number() >= 3_051_003, "SQLite {version}");
}
