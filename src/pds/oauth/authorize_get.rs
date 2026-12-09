//! OAuth Authorization endpoint (GET).
//!
//! GET /oauth/authorize
//!
//! Displays the authorization form for the user to approve or deny access.

use std::{collections::HashMap, sync::Arc};

use axum::{
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    response::{Html, IntoResponse},
    Json,
};
use serde::Deserialize;

use crate::pds::db::StatisticKey;
use crate::pds::server::PdsState;
use crate::ws::DEFAULT_APP_VIEW_HOST_NAME;

use super::helpers::{get_caller_info, get_form_value, html_encode, is_oauth_enabled, is_passkeys_enabled};
use super::scope_resolution::resolve_scopes;
use super::space_permission::SpacePermission;

/// Query parameters for authorization request.
#[derive(Deserialize)]
pub struct AuthorizeParams {
    /// OAuth client identifier.
    client_id: Option<String>,
    /// Request URI from PAR.
    request_uri: Option<String>,
}

/// GET /oauth/authorize
///
/// Displays the OAuth authorization form.
pub async fn oauth_authorize_get(
    State(state): State<Arc<PdsState>>,
    headers: HeaderMap,
    Query(params): Query<AuthorizeParams>,
) -> impl IntoResponse {
    // Check if OAuth is enabled
    if !is_oauth_enabled(&state.db) {
        return (StatusCode::FORBIDDEN, Json(serde_json::json!({}))).into_response();
    }

    // Increment statistics
    let (ip_address, user_agent) = get_caller_info(&headers, None);
    let stat_key = StatisticKey {
        name: "oauth/authorize GET".to_string(),
        ip_address,
        user_agent,
    };
    let _ = state.db.increment_statistic_for_endpoint(&stat_key);

    // Validate required parameters
    let client_id = match params.client_id {
        Some(id) if !id.is_empty() => id,
        _ => {
            state.log.warning("[OAUTH] authorize GET: Missing client_id");
            return (StatusCode::BAD_REQUEST, Json(serde_json::json!({}))).into_response();
        }
    };

    let request_uri = match params.request_uri {
        Some(uri) if !uri.is_empty() => uri,
        _ => {
            state.log.warning("[OAUTH] authorize GET: Missing request_uri");
            return (StatusCode::BAD_REQUEST, Json(serde_json::json!({}))).into_response();
        }
    };

    // Load OAuth request
    let oauth_request = match state.db.get_oauth_request(&request_uri) {
        Ok(req) => req,
        Err(e) => {
            state.log.warning(&format!(
                "[OAUTH] authorize GET: OAuth request not found or expired. request_uri={} error={}",
                request_uri, e
            ));
            return (StatusCode::UNAUTHORIZED, Json(serde_json::json!({}))).into_response();
        }
    };

    // Get scope from the original request body
    let scope = get_form_value(&oauth_request.body, "scope").unwrap_or_default();

    // Resolve any `include:<nsid>` permission sets into concrete granular scopes
    // so the consent page can show the user what will actually be granted. This
    // goes through the LocalFileSystem lexicon cache, so it populates the cache
    // that the subsequent token exchange reuses (no duplicate network fetch).
    let app_view_host_name = state
        .db
        .get_config_property("AppViewHostName")
        .unwrap_or_else(|_| DEFAULT_APP_VIEW_HOST_NAME.to_string());
    let resolved_scope = resolve_scopes(&scope, &state.lfs, &app_view_host_name, state.log).await;
    let space_titles =
        resolve_space_type_titles(&resolved_scope, &state, &app_view_host_name).await;

    // Generate HTML form
    let html = generate_auth_form(
        &request_uri,
        &client_id,
        &scope,
        &resolved_scope,
        &space_titles,
        false,
        is_passkeys_enabled(&state.db),
    );
    Html(html).into_response()
}

pub(super) async fn resolve_space_type_titles(
    scope: &str,
    state: &PdsState,
    app_view_host_name: &str,
) -> HashMap<String, String> {
    let space_types: std::collections::BTreeSet<_> = scope
        .split_whitespace()
        .filter_map(SpacePermission::parse)
        .map(|permission| permission.space_type().to_string())
        .filter(|space_type| space_type != "*")
        .collect();
    let mut titles = HashMap::new();
    for space_type in space_types {
        match state
            .lfs
            .resolve_lexicon_schema(&space_type, None, app_view_host_name)
            .await
        {
            Ok(schema) => {
                let title = schema
                    .get("value")
                    .and_then(|value| value.get("defs"))
                    .or_else(|| schema.get("defs"))
                    .and_then(|defs| defs.get("main"))
                    .and_then(|main| main.get("title"))
                    .and_then(serde_json::Value::as_str)
                    .filter(|title| !title.trim().is_empty());
                if let Some(title) = title {
                    titles.insert(space_type, title.to_string());
                }
            }
            Err(error) => state.log.warning(&format!(
                "[OAUTH] Failed to resolve space type title for {}: {error}",
                space_type
            )),
        }
    }
    titles
}

fn format_scope_item(scope: &str, space_titles: &HashMap<String, String>) -> String {
    let title = SpacePermission::parse(scope)
        .and_then(|permission| space_titles.get(permission.space_type()).map(String::as_str));
    match title {
        Some(title) => format!(
            "<li><code>{}</code><span class=\"space-title\">{}</span></li>",
            html_encode(scope),
            html_encode(title)
        ),
        None => format!("<li><code>{}</code></li>", html_encode(scope)),
    }
}

fn format_scope_details(scope: &str, space_titles: &HashMap<String, String>) -> String {
    let tokens = scope.split_whitespace();
    let count = tokens.clone().count();
    let suffix = if count == 1 { "" } else { "s" };
    let items: String = tokens.map(|s| format_scope_item(s, space_titles)).collect();
    format!(
        r#"<details class="scope-details">
<summary>{count} scope{suffix}</summary>
<ul class="scope-list scope-indent">{items}</ul>
</details>"#
    )
}

/// Generate the HTML authorization form.
pub fn generate_auth_form(
    request_uri: &str,
    client_id: &str,
    scope: &str,
    resolved_scope: &str,
    space_titles: &HashMap<String, String>,
    failed: bool,
    passkeys_enabled: bool,
) -> String {
    let safe_request_uri = html_encode(request_uri);
    let safe_client_id = html_encode(client_id);

    let requested_details = format_scope_details(scope, space_titles);
    let requested_section = format!(
        r#"<h2 class="perm-heading">Requested permissions</h2>
{requested_details}"#
    );

    // Build the "will be granted" section. The requested scope can contain opaque
    // `include:<nsid>` permission-set tokens; the resolved scope expands those into
    // the concrete granular permissions actually granted. We only show the resolved
    // breakdown when it differs from the raw request (i.e. something was expanded),
    // to avoid redundant noise for already-concrete scopes.
    let resolved_section = if !resolved_scope.is_empty() && resolved_scope != scope {
        let details = format_scope_details(resolved_scope, space_titles);
        format!(
            r#"<h2 class="perm-heading">Granted permissions</h2>
<p class="perm-subtitle">The requested permissions above expand to the following, which will be granted:</p>
{details}"#
        )
    } else {
        String::new()
    };

    let failed_message = if failed {
        r#"<p class="auth-failed">Authentication failed. Please try again.</p>"#
    } else {
        ""
    };

    let passkey_section = if passkeys_enabled {
        format!(
            r#"
        <div id="passkey-section">
            <button type="button" id="passkey-btn" class="passkey-btn" onclick="loginWithPasskey()">Authorize with Passkey</button>
            <div id="passkey-error" class="error-msg"></div>
        </div>
        
        <div class="divider"><span>or</span></div>
        "#
        )
    } else {
        String::new()
    };

    let passkey_script = if passkeys_enabled {
        format!(
            r#"
        const requestUri = '{safe_request_uri}';
        const clientId = '{safe_client_id}';
        
        async function loginWithPasskey() {{
            const btn = document.getElementById('passkey-btn');
            const errorDiv = document.getElementById('passkey-error');
            errorDiv.style.display = 'none';
            btn.disabled = true;
            btn.textContent = 'Authenticating...';
            
            try {{
                // Fetch authentication options from server
                const optionsResponse = await fetch('/oauth/passkeyauthenticationoptions', {{
                    method: 'POST',
                    headers: {{ 'Content-Type': 'application/json' }},
                    body: JSON.stringify({{ request_uri: requestUri, client_id: clientId }})
                }});
                
                if (!optionsResponse.ok) {{
                    const err = await optionsResponse.json();
                    throw new Error(err.error || 'Failed to get authentication options');
                }}
                
                const options = await optionsResponse.json();
                
                // Convert base64url strings to ArrayBuffers
                options.challenge = base64urlToBuffer(options.challenge);
                if (options.allowCredentials) {{
                    options.allowCredentials = options.allowCredentials.map(cred => ({{
                        ...cred,
                        id: base64urlToBuffer(cred.id)
                    }}));
                }}
                
                // Get credential using WebAuthn API
                const assertion = await navigator.credentials.get({{ publicKey: options }});
                
                // Prepare assertion data for server
                const assertionData = {{
                    id: bufferToBase64url(assertion.rawId),
                    rawId: bufferToBase64url(assertion.rawId),
                    type: assertion.type,
                    request_uri: requestUri,
                    client_id: clientId,
                    response: {{
                        clientDataJSON: bufferToBase64url(assertion.response.clientDataJSON),
                        authenticatorData: bufferToBase64url(assertion.response.authenticatorData),
                        signature: bufferToBase64url(assertion.response.signature),
                        userHandle: assertion.response.userHandle ? bufferToBase64url(assertion.response.userHandle) : null
                    }}
                }};
                
                // Send assertion to server for verification
                const authResponse = await fetch('/oauth/authenticatepasskey', {{
                    method: 'POST',
                    headers: {{ 'Content-Type': 'application/json' }},
                    body: JSON.stringify(assertionData)
                }});
                
                if (authResponse.ok) {{
                    const result = await authResponse.json();
                    if (result.redirect_url) {{
                        window.location.href = result.redirect_url;
                    }} else {{
                        throw new Error('No redirect URL in response');
                    }}
                }} else {{
                    const err = await authResponse.json();
                    throw new Error(err.error || 'Authentication failed');
                }}
            }} catch (err) {{
                console.error('Passkey authentication error:', err);
                errorDiv.textContent = err.message || 'Passkey authentication failed';
                errorDiv.style.display = 'block';
                btn.disabled = false;
                btn.textContent = 'Authorize with Passkey';
            }}
        }}
        
        function base64urlToBuffer(base64url) {{
            const base64 = base64url.replace(/-/g, '+').replace(/_/g, '/');
            const padding = '='.repeat((4 - base64.length % 4) % 4);
            const binary = atob(base64 + padding);
            const bytes = new Uint8Array(binary.length);
            for (let i = 0; i < binary.length; i++) {{
                bytes[i] = binary.charCodeAt(i);
            }}
            return bytes.buffer;
        }}
        
        function bufferToBase64url(buffer) {{
            const bytes = new Uint8Array(buffer);
            let binary = '';
            for (let i = 0; i < bytes.length; i++) {{
                binary += String.fromCharCode(bytes[i]);
            }}
            const base64 = btoa(binary);
            return base64.replace(/\+/g, '-').replace(/\//g, '_').replace(/=/g, '');
        }}
        
        // Check if passkeys are supported and hide button if not
        if (!window.PublicKeyCredential) {{
            document.getElementById('passkey-section').style.display = 'none';
            document.querySelector('.divider').style.display = 'none';
        }}
        "#
        )
    } else {
        String::new()
    };

    format!(
        r#"<!DOCTYPE html>
<html>
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Authorize {safe_client_id}</title>
<style>
    body {{ background-color: #16181c; color: #e7e9ea; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif; padding: 40px 20px; }}
    .container {{ max-width: 500px; margin: 0 0 0 40px; }}
    h1 {{ color: #8899a6; margin-bottom: 24px; }}
    p {{ margin-bottom: 16px; line-height: 1.5; }}
    code {{ background-color: #2f3336; padding: 2px 6px; border-radius: 4px; }}
    ul.scope-list {{ list-style: none; padding: 0; margin: 0 0 16px 0; }}
    ul.scope-list li {{ margin-bottom: 8px; }}
    ul.scope-list code {{ display: inline-block; word-break: break-all; }}
    .space-title {{ margin-left: 8px; color: #8899a6; }}
    ul.scope-indent {{ margin-left: 24px; }}
    .scope-details {{ margin-bottom: 16px; }}
    .scope-details summary {{ color: #1d9bf0; cursor: pointer; }}
    .scope-details[open] summary {{ margin-bottom: 8px; }}
    h2.perm-heading {{ color: #e7e9ea; font-size: 18px; font-weight: 700; margin: 24px 0 8px 0; }}
    p.perm-subtitle {{ color: #8899a6; margin: 0 0 8px 0; }}
    a {{ color: #1d9bf0; text-decoration: none; }}
    a:hover {{ text-decoration: underline; }}
    label {{ display: block; margin-bottom: 6px; color: #8899a6; }}
    input[type="text"], input[type="password"] {{ width: 100%; padding: 12px; margin-bottom: 16px; background-color: #2f3336; border: 1px solid #3d4144; border-radius: 6px; color: #e7e9ea; font-size: 16px; box-sizing: border-box; }}
    input:focus {{ outline: none; border-color: #1d9bf0; }}
    button {{ background-color: #4caf50; color: white; border: none; padding: 12px 24px; border-radius: 6px; font-size: 16px; font-weight: bold; cursor: pointer; }}
    button:hover {{ background-color: #388e3c; }}
    .passkey-btn {{ background-color: #4caf50; width: 100%; margin-bottom: 16px; }}
    .passkey-btn:hover {{ background-color: #388e3c; }}
    .passkey-btn:disabled {{ background-color: #2f3336; color: #8899a6; cursor: not-allowed; }}
    .divider {{ display: flex; align-items: center; margin: 24px 0; color: #8899a6; }}
    .divider::before, .divider::after {{ content: ''; flex: 1; border-bottom: 1px solid #3d4144; }}
    .divider span {{ padding: 0 16px; }}
    .error-msg {{ color: #f44336; margin-bottom: 16px; display: none; }}
    .auth-failed {{ color: #f44336; margin-bottom: 16px; }}
    @media (max-width: 700px) {{
        body {{ padding: 20px 16px; }}
        .container {{ margin: 0; max-width: 100%; }}
        h1 {{ font-size: 24px; margin-bottom: 16px; }}
    }}
</style>
</head>
<body>
<div class="container">
<h1>Authorize {safe_client_id}</h1>
{failed_message}
<p><strong>{safe_client_id}</strong> is requesting access to your account.</p>
{requested_section}
{resolved_section}

{passkey_section}

<form method="post" action="/oauth/authorize">
    <input type="hidden" name="request_uri" value="{safe_request_uri}" />
    <input type="hidden" name="client_id" value="{safe_client_id}" />
    <label for="username">Username</label>
    <input type="text" id="username" name="username" />
    <label for="password">Password</label>
    <input type="password" id="password" name="password" />
    <button type="submit">Authorize with Password</button>
</form>
</div>
<script>
{passkey_script}
</script>
</body>
</html>"#
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consent_form_collapses_requested_and_expanded_scopes() {
        let html = generate_auth_form(
            "request",
            "client",
            "atproto\tinclude:com.example.permissions\n",
            "atproto repo:com.example.post?action=read blob:image/*",
            &HashMap::new(),
            false,
            true,
        );
        assert_eq!(html.matches(r#"<details class="scope-details">"#).count(), 2);
        assert!(html.contains("<summary>2 scopes</summary>"));
        assert!(html.contains("<summary>3 scopes</summary>"));
        assert!(html.contains("<li><code>include:com.example.permissions</code></li>"));
        assert!(html.contains("<li><code>repo:com.example.post?action=read</code></li>"));
        assert!(!html.contains(r#"<details class="scope-details" open"#));
        assert!(html.contains("Authorize with Passkey"));
        assert!(html.contains("Authorize with Password"));
    }

    #[test]
    fn consent_form_counts_empty_and_single_scopes_without_redundant_expansion() {
        for (scope, summary) in [("", "0 scopes"), ("atproto", "1 scope")] {
            let html = generate_auth_form(
                "request",
                "client",
                scope,
                scope,
                &HashMap::new(),
                false,
                false,
            );
            assert!(html.contains(&format!("<summary>{summary}</summary>")));
            assert_eq!(html.matches(r#"<details class="scope-details">"#).count(), 1);
            assert!(!html.contains("Granted permissions"));
        }
    }

    #[test]
    fn consent_form_shows_space_type_titles_as_escaped_text() {
        let titles = HashMap::from([(
            "com.example.forum".to_string(),
            "<Forum & Friends>".to_string(),
        )]);
        let html = generate_auth_form(
            "request",
            "client",
            "space:com.example.forum?action=read",
            "space:com.example.forum?action=read",
            &titles,
            false,
            false,
        );
        assert!(html.contains("&lt;Forum &amp; Friends&gt;"));
        assert!(!html.contains("<Forum & Friends>"));
    }
}
