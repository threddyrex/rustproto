//! Read-only overview of managed spaces and local space repository activity.

use std::{net::SocketAddr, sync::Arc};

use axum::{
    extract::{ConnectInfo, State},
    http::{HeaderMap, StatusCode},
    response::{Html, IntoResponse, Redirect},
};
use rusqlite::Connection;
use tower_cookies::Cookies;

use super::{get_base_styles, get_navbar_css, get_navbar_html, is_admin_enabled, is_authenticated};
use crate::pds::db::StatisticKey;
use crate::pds::server::PdsState;
use crate::pds::xrpc::get_caller_info;

pub async fn admin_spaces(
    State(state): State<Arc<PdsState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    cookies: Cookies,
) -> impl IntoResponse {
    let (ip_address, user_agent) = get_caller_info(&headers, Some(addr));
    if !is_admin_enabled(&state.db) {
        return (StatusCode::FORBIDDEN, "Admin dashboard is disabled. Set FeatureEnabled_AdminDashboard=1 in ConfigProperty table.").into_response();
    }
    if !is_authenticated(&state.db, &cookies, &ip_address) {
        return Redirect::to("/admin/login").into_response();
    }

    let _ = state.db.increment_statistic_for_endpoint(&StatisticKey {
        name: "admin/spaces".to_string(),
        ip_address,
        user_agent,
    });

    let hostname = state
        .db
        .get_config_property("PdsHostname")
        .unwrap_or_else(|_| "(PdsHostname not set)".to_string());
    let data = state
        .db
        .get_connection_read_only()
        .and_then(|conn| load_dashboard(&conn).map_err(Into::into));
    match data {
        Ok(data) => Html(build_page(&hostname, &data)).into_response(),
        Err(error) => {
            state
                .log
                .error(&format!("Failed to load Spaces dashboard: {error}"));
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to load Spaces dashboard.",
            )
                .into_response()
        }
    }
}

#[derive(Default)]
struct Dashboard {
    spaces: Vec<Vec<String>>,
    repos: Vec<Vec<String>>,
    registrations: Vec<Vec<String>>,
    notices: Vec<Vec<String>>,
    sync_registrations: Vec<Vec<String>>,
    deliveries: Vec<Vec<String>>,
}

fn query_rows(conn: &Connection, sql: &str, columns: usize) -> rusqlite::Result<Vec<Vec<String>>> {
    let mut statement = conn.prepare(sql)?;
    let rows = statement.query_map([], |row| (0..columns).map(|index| row.get(index)).collect())?;
    rows.collect()
}

fn query_optional_table(
    conn: &Connection,
    table: &str,
    sql: &str,
    columns: usize,
) -> rusqlite::Result<Vec<Vec<String>>> {
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        [table],
        |row| row.get(0),
    )?;
    if exists {
        query_rows(conn, sql, columns)
    } else {
        Ok(Vec::new())
    }
}

fn load_dashboard(conn: &Connection) -> rusqlite::Result<Dashboard> {
    Ok(Dashboard {
        spaces: query_rows(
            conn,
            "SELECT Uri, OwnerDid, SpaceType, Skey, PolicyJson, AppAccessJson, CreatedDate
             FROM Space ORDER BY CreatedDate DESC, Uri",
            7,
        )?,
        repos: query_rows(
            conn,
            "SELECT r.Space, r.Repo, r.Rev, CAST(COUNT(s.Rkey) AS TEXT),
                    COALESCE(MAX(s.IndexedAt), '-')
             FROM SpaceRepo r LEFT JOIN SpaceRecord s ON s.Space = r.Space AND s.Repo = r.Repo
             GROUP BY r.Space, r.Repo, r.Rev ORDER BY r.Space, r.Repo",
            5,
        )?,
        registrations: query_rows(
            conn,
            "SELECT SpaceUri, Service, CreatedDate FROM SpaceNotifyRegistration
             ORDER BY CreatedDate DESC, SpaceUri, Service",
            3,
        )?,
        notices: query_rows(
            conn,
            "SELECT Space, Repo, RepoRev, CAST(Attempts AS TEXT), CreatedDate
             FROM SpaceRepoNotice ORDER BY CreatedDate, Space, Repo",
            5,
        )?,
        sync_registrations: query_optional_table(
            conn,
            "SpaceSyncRegistration",
            "SELECT Space, Endpoint, datetime(Expires, 'unixepoch') || ' UTC',
                    CASE WHEN Expires <= unixepoch() THEN 'Expired' ELSE 'Active' END
             FROM SpaceSyncRegistration ORDER BY Expires, Space, Endpoint",
            4,
        )?,
        deliveries: query_optional_table(
            conn,
            "SpaceSyncDelivery",
            "SELECT Space, Endpoint, Kind, CAST(COUNT(*) AS TEXT),
                    CAST(MAX(Attempts) AS TEXT), datetime(MIN(RetryAt), 'unixepoch') || ' UTC'
             FROM SpaceSyncDelivery GROUP BY Space, Endpoint, Kind
             ORDER BY MIN(RetryAt), Space, Endpoint",
            6,
        )?,
    })
}

fn escape_html(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

fn table(title: &str, description: &str, headings: &[&str], rows: &[Vec<String>]) -> String {
    let header = headings
        .iter()
        .map(|heading| format!("<th scope=\"col\">{}</th>", escape_html(heading)))
        .collect::<String>();
    let body = if rows.is_empty() {
        format!(
            "<tr><td colspan=\"{}\" class=\"empty\">None found.</td></tr>",
            headings.len()
        )
    } else {
        rows.iter()
            .map(|row| {
                let cells = row
                    .iter()
                    .map(|cell| format!("<td>{}</td>", escape_html(cell)))
                    .collect::<String>();
                format!("<tr>{cells}</tr>")
            })
            .collect()
    };
    format!(
        "<section><h2>{} <span class=\"count\">({})</span></h2><p>{}</p><div class=\"table-scroll\"><table><thead><tr>{header}</tr></thead><tbody>{body}</tbody></table></div></section>",
        escape_html(title),
        rows.len(),
        escape_html(description)
    )
}

fn build_page(hostname: &str, data: &Dashboard) -> String {
    let spaces = table(
        "Managed spaces",
        "Spaces managed by this PDS and their access configuration.",
        &[
            "Space URI",
            "Owner DID",
            "Type",
            "Key",
            "Policy",
            "App access",
            "Created",
        ],
        &data.spaces,
    );
    let repos = table(
        "Local space repositories",
        "Repositories stored on this PDS, including repositories in spaces managed elsewhere.",
        &[
            "Space URI",
            "Repo DID",
            "Revision",
            "Records",
            "Last record indexed",
        ],
        &data.repos,
    );
    let registrations = table(
        "Notification registrations",
        "Services registered for space activity notifications.",
        &["Space URI", "Service", "Created"],
        &data.registrations,
    );
    let notices = table(
        "Pending repo notices",
        "Repo updates awaiting notification to the space authority.",
        &["Space URI", "Repo DID", "Revision", "Attempts", "Queued"],
        &data.notices,
    );
    let sync_registrations = table(
        "Sync registrations",
        "Notification endpoints registered with this space authority.",
        &["Space URI", "Endpoint", "Expires", "Status"],
        &data.sync_registrations,
    );
    let deliveries = table(
        "Pending sync deliveries",
        "Queued deliveries grouped by space, endpoint and notification type.",
        &[
            "Space URI",
            "Endpoint",
            "Type",
            "Queued",
            "Max attempts",
            "Next retry",
        ],
        &data.deliveries,
    );
    format!(
        r#"<!DOCTYPE html>
<html><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Admin - Spaces - {hostname}</title><style>{base}{nav_css}
.container {{ max-width: none; margin-right: 20px; }}
.table-scroll {{ overflow-x: auto; }}
table {{ width: max-content; min-width: 100%; }}
th, td {{ vertical-align: top; overflow-wrap: anywhere; max-width: 360px; }}
.count, .empty, section p {{ color: #8899a6; }}
section p {{ margin: 0; }}
@media (max-width: 700px) {{ .container {{ margin-right: 0; }} }}
</style></head><body><div class="container">{navbar}<h1>Spaces</h1>
{spaces}{repos}{registrations}{notices}{sync_registrations}{deliveries}</div></body></html>"#,
        hostname = escape_html(hostname),
        base = get_base_styles(),
        nav_css = get_navbar_css(),
        navbar = get_navbar_html("spaces")
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{log::Logger, pds::db::PdsDb};

    #[test]
    fn dashboard_reads_and_escapes_space_data() {
        let conn = Connection::open_in_memory().unwrap();
        let log = Logger::default_logger();
        PdsDb::create_table_space(&conn, &log).unwrap();
        PdsDb::create_table_space_notify_registration(&conn, &log).unwrap();
        PdsDb::create_tables_space_repo(&conn, &log).unwrap();
        conn.execute_batch(
            "INSERT INTO Space VALUES ('local', 'owner', 'type', 'key', '<script>', '{}', '2026');
             INSERT INTO SpaceRepo VALUES ('remote', 'repo', 'rev', X'00');
             INSERT INTO SpaceRecord VALUES ('remote', 'repo', 'collection', 'key', 'cid', X'00', 'rev', '2026');
             INSERT INTO SpaceNotifyRegistration VALUES ('local', 'service', '2026');
             INSERT INTO SpaceRepoNotice VALUES ('remote', 'repo', 'rev', X'00', 3, '2026');"
        ).unwrap();
        let data = load_dashboard(&conn).unwrap();
        assert_eq!(data.spaces.len(), 1);
        assert_eq!(data.repos[0], ["remote", "repo", "rev", "1", "2026"]);
        assert_eq!(data.registrations.len(), 1);
        assert_eq!(data.notices[0][3], "3");
        assert!(data.sync_registrations.is_empty());
        assert!(data.deliveries.is_empty());
        let html = build_page("<host>", &data);
        assert!(html.contains("&lt;script&gt;"));
        assert!(html.contains("&lt;host&gt;"));
        assert!(!html.contains("<script>"));
    }

    #[test]
    fn empty_dashboard_shows_empty_tables() {
        let html = build_page("host", &Dashboard::default());
        assert_eq!(html.matches("None found.").count(), 6);
    }

    #[test]
    fn sync_queues_are_read_without_exposing_tokens() {
        let conn = Connection::open_in_memory().unwrap();
        let log = Logger::default_logger();
        PdsDb::create_table_space(&conn, &log).unwrap();
        PdsDb::create_table_space_notify_registration(&conn, &log).unwrap();
        PdsDb::create_tables_space_repo(&conn, &log).unwrap();
        conn.execute_batch(
            "CREATE TABLE SpaceSyncRegistration (Space TEXT, Endpoint TEXT, Token TEXT, Expires INTEGER);
             CREATE TABLE SpaceSyncDelivery (Space TEXT, Endpoint TEXT, Token TEXT, Kind TEXT, Attempts INTEGER, RetryAt INTEGER);
             INSERT INTO SpaceSyncRegistration VALUES ('local', 'https://example.test', 'secret-token', 1);
             INSERT INTO SpaceSyncDelivery VALUES ('local', 'https://example.test', 'secret-token', 'update', 2, 1);
             INSERT INTO SpaceSyncDelivery VALUES ('local', 'https://example.test', 'another-token', 'update', 4, 2);"
        ).unwrap();
        let data = load_dashboard(&conn).unwrap();
        assert_eq!(data.sync_registrations[0][3], "Expired");
        assert_eq!(data.deliveries[0][3], "2");
        assert_eq!(data.deliveries[0][4], "4");
        assert!(!build_page("host", &data).contains("secret-token"));
    }
}
