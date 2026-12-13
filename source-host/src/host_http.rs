use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock};
use std::time::Duration;

use reqwest::cookie::CookieStore;
use serde::{Deserialize, Serialize};
use suwayomi_source_api::{Http, Request, Response, SourceError};
use tokio::sync::{Mutex as AsyncMutex, watch};

use suwayomi_config::ServerConfig;

use super::http_pool::{solver_http_client, tuned_client};

const ERROR_CODES: [u16; 2] = [403, 503];
const SERVER_CHECK: [&str; 2] = ["cloudflare-nginx", "cloudflare"];
const COOKIE_NAMES: [&str; 1] = ["cf_clearance"];

const DEFAULT_URL: &str = "http://localhost:8191";
const DEFAULT_TIMEOUT_SECS: i32 = 60;
const DEFAULT_SESSION_NAME: &str = "suwayomi";
const DEFAULT_SESSION_TTL: i32 = 15;

#[derive(Debug)]
enum Error {
    SolverRequest { host: String, error: reqwest::Error },
    SolverStatus { host: String, status: u16 },
    SolverResponse { host: String, error: reqwest::Error },
    MissingClearance { host: String },
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SolverRequest { host, error } => {
                write!(formatter, "FlareSolverr request failed for {host}: {error}")
            }
            Self::SolverStatus { host, status } => {
                write!(formatter, "FlareSolverr returned HTTP {status} for {host}")
            }
            Self::SolverResponse { host, error } => {
                write!(
                    formatter,
                    "FlareSolverr invalid response for {host}: {error}"
                )
            }
            Self::MissingClearance { host } => write!(
                formatter,
                "Cloudflare challenge failed to resolve for {host}: missing cf_clearance cookie"
            ),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::SolverRequest { error, .. } | Self::SolverResponse { error, .. } => Some(error),
            Self::SolverStatus { .. } | Self::MissingClearance { .. } => None,
        }
    }
}

impl From<Error> for SourceError {
    fn from(error: Error) -> Self {
        Self::Other(error.to_string())
    }
}

#[derive(Clone)]
enum InflightOutcome {
    Pending,
    Bypassed { user_agent: String },
    NotDetected,
    Failed(SourceError),
}

struct InflightEntry {
    id: u64,
    rx: watch::Receiver<InflightOutcome>,
}

enum InflightRole {
    Leader(u64, watch::Sender<InflightOutcome>),
    Waiter(watch::Receiver<InflightOutcome>),
}

struct InflightGuard<'a> {
    map: &'a StdMutex<HashMap<String, InflightEntry>>,
    host: String,
    id: u64,
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut map) = self.map.lock()
            && map.get(&self.host).is_some_and(|entry| entry.id == self.id)
        {
            map.remove(&self.host);
        }
    }
}

struct FlareSolverrSettings {
    enabled: bool,
    url: String,
    timeout_secs: i32,
    session_name: String,
    session_ttl: i32,
    as_response_fallback: bool,
    socks_proxy: Option<String>,
}

impl FlareSolverrSettings {
    fn from_config(config: Option<&ServerConfig>) -> Self {
        let enabled = cfg_bool(config, "flareSolverrEnabled", false);
        let url = cfg_str(config, "flareSolverrUrl", DEFAULT_URL);
        let timeout_secs = cfg_i32(config, "flareSolverrTimeout", DEFAULT_TIMEOUT_SECS);
        let session_name = cfg_str(config, "flareSolverrSessionName", DEFAULT_SESSION_NAME);
        let session_ttl = cfg_i32(config, "flareSolverrSessionTtl", DEFAULT_SESSION_TTL);
        let as_response_fallback = cfg_bool(config, "flareSolverrAsResponseFallback", false);
        let socks_proxy = build_socks_proxy_url(config);
        Self {
            enabled,
            url,
            timeout_secs,
            session_name,
            session_ttl,
            as_response_fallback,
            socks_proxy,
        }
    }
}

#[derive(Serialize)]
struct FlareSolverCookie {
    name: String,
    value: String,
}

#[derive(Serialize)]
struct FlareSolverProxy {
    url: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FlareSolverRequest {
    cmd: String,
    url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_timeout: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session: Option<String>,
    #[serde(
        rename = "session_ttl_minutes",
        skip_serializing_if = "Option::is_none"
    )]
    session_ttl_minutes: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cookies: Option<Vec<FlareSolverCookie>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    return_only_cookies: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    proxy: Option<FlareSolverProxy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    post_data: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FlareSolverSolutionCookie {
    name: String,
    value: String,
    domain: String,
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    expires: Option<f64>,
    #[serde(default)]
    http_only: Option<bool>,
    #[serde(default)]
    secure: Option<bool>,
    #[serde(default)]
    same_site: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FlareSolverSolution {
    status: u16,
    #[serde(default)]
    response: Option<String>,
    #[serde(default)]
    cookies: Vec<FlareSolverSolutionCookie>,
    #[serde(default)]
    user_agent: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FlareSolverResponse {
    status: String,
    solution: FlareSolverSolution,
    #[serde(default)]
    message: String,
}

impl FlareSolverSolution {
    fn has_clearance(&self) -> bool {
        self.cookies
            .iter()
            .any(|cookie| COOKIE_NAMES.contains(&cookie.name.as_str()) && !cookie.value.is_empty())
    }
}

struct OriginRequest {
    request: reqwest::Request,
    url: String,
}

pub struct HostHttp {
    client: reqwest::Client,
    cookie_jar: Arc<reqwest::cookie::Jar>,
    has_user_agents: AtomicBool,
    user_agents: RwLock<HashMap<String, String>>,
    config: Option<Arc<ServerConfig>>,
    inflight: StdMutex<HashMap<String, InflightEntry>>,
    next_inflight_id: AtomicU64,
    solver_lock: AsyncMutex<()>,
}

impl HostHttp {
    pub fn new(user_agent: &str) -> Result<Self, SourceError> {
        Self::with_config(user_agent, None)
    }

    pub fn with_config(
        user_agent: &str,
        config: Option<Arc<ServerConfig>>,
    ) -> Result<Self, SourceError> {
        let cookie_jar = Arc::new(reqwest::cookie::Jar::default());
        let client = tuned_client()
            .connect_timeout(Duration::from_secs(15))
            .read_timeout(Duration::from_secs(60))
            .user_agent(user_agent)
            .cookie_provider(Arc::clone(&cookie_jar))
            .build()
            .map_err(|error| SourceError::Other(error.to_string()))?;
        Ok(Self {
            client,
            cookie_jar,
            has_user_agents: AtomicBool::new(false),
            user_agents: RwLock::new(HashMap::new()),
            config,
            inflight: StdMutex::new(HashMap::new()),
            next_inflight_id: AtomicU64::new(1),
            solver_lock: AsyncMutex::new(()),
        })
    }

    fn prepare(&self, request: Request) -> Result<OriginRequest, SourceError> {
        let method = reqwest::Method::from_bytes(request.method.as_bytes())
            .map_err(|error| SourceError::Other(error.to_string()))?;
        let url = request.url;
        let parsed = url::Url::parse(&url).map_err(|_| SourceError::Io {
            host_unreachable: false,
        })?;
        let agent = if self.has_user_agents.load(Ordering::Acquire) {
            parsed
                .host_str()
                .and_then(|host| self.user_agents.read().ok()?.get(host).cloned())
        } else {
            None
        };
        let mut builder = self.client.request(method, parsed);
        for (name, value) in request.headers {
            if agent.is_some() && name.eq_ignore_ascii_case("user-agent") {
                continue;
            }
            builder = builder.header(name, value);
        }
        if let Some(agent) = agent {
            builder = builder.header(reqwest::header::USER_AGENT, agent);
        }
        if let Some(body) = request.body {
            builder = builder.body(body);
        }
        let request = builder.build().map_err(|error| request_error(&error))?;
        Ok(OriginRequest { request, url })
    }

    async fn replay(
        &self,
        request: &OriginRequest,
        user_agent: &str,
    ) -> Result<Response, SourceError> {
        let mut request = clone_request(&request.request)?;
        set_user_agent(&mut request, user_agent)?;
        self.send_raw(request).await
    }

    async fn send_raw(&self, request: reqwest::Request) -> Result<Response, SourceError> {
        let response = self
            .client
            .execute(request)
            .await
            .map_err(|error| request_error(&error))?;
        let code = response.status().as_u16();
        let url = response.url().to_string();
        let headers = response
            .headers()
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_owned(),
                    String::from_utf8_lossy(value.as_bytes()).into_owned(),
                )
            })
            .collect();
        let body = Vec::from(
            response
                .bytes()
                .await
                .map_err(|error| request_error(&error))?,
        );
        Ok(Response {
            code,
            url,
            headers,
            body,
        })
    }

    fn enter_inflight(&self, host: &str) -> InflightRole {
        let Ok(mut map) = self.inflight.lock() else {
            let id = self.next_inflight_id.fetch_add(1, Ordering::Relaxed);
            let (tx, _) = watch::channel(InflightOutcome::Pending);
            return InflightRole::Leader(id, tx);
        };
        if let Some(entry) = map.get(host) {
            return InflightRole::Waiter(entry.rx.clone());
        }
        let id = self.next_inflight_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = watch::channel(InflightOutcome::Pending);
        map.insert(host.to_owned(), InflightEntry { id, rx });
        InflightRole::Leader(id, tx)
    }

    fn set_host_user_agent(&self, host: &str, user_agent: &str) {
        const MAX_USER_AGENT_HOSTS: usize = 512;
        if user_agent.is_empty() {
            return;
        }
        if let Ok(mut agents) = self.user_agents.write() {
            if agents.len() >= MAX_USER_AGENT_HOSTS
                && !agents.contains_key(host)
                && let Some(evict_key) = agents.keys().next().cloned()
            {
                agents.remove(&evict_key);
            }
            agents.insert(host.to_owned(), user_agent.to_owned());
            self.has_user_agents.store(true, Ordering::Release);
        }
    }

    async fn resolve_cloudflare(
        &self,
        request: &OriginRequest,
        original_response: Response,
        host: &str,
        settings: &FlareSolverrSettings,
    ) -> Result<Response, SourceError> {
        loop {
            match self.enter_inflight(host) {
                InflightRole::Waiter(rx) => match wait_inflight(rx, host).await {
                    InflightOutcome::Bypassed { user_agent } => {
                        return self.replay(request, &user_agent).await;
                    }
                    InflightOutcome::NotDetected | InflightOutcome::Pending => {}
                    InflightOutcome::Failed(error) => return Err(error),
                },
                InflightRole::Leader(id, tx) => {
                    let guard = InflightGuard {
                        map: &self.inflight,
                        host: host.to_owned(),
                        id,
                    };
                    return self
                        .run_leader_solve(request, original_response, host, settings, tx, guard)
                        .await;
                }
            }
        }
    }

    async fn run_leader_solve(
        &self,
        request: &OriginRequest,
        original_response: Response,
        host: &str,
        settings: &FlareSolverrSettings,
        tx: watch::Sender<InflightOutcome>,
        guard: InflightGuard<'_>,
    ) -> Result<Response, SourceError> {
        let flare = match self.call_flaresolverr(request, host, settings).await {
            Ok(flare) => flare,
            Err(error) => {
                let error = SourceError::from(error);
                let _ = tx.send(InflightOutcome::Failed(error.clone()));
                drop(guard);
                return Err(error);
            }
        };
        if flare.status != "ok" {
            let error =
                SourceError::Other(format!("Cloudflare solver reported failure for {host}"));
            let _ = tx.send(InflightOutcome::Failed(error.clone()));
            return Err(error);
        }
        let byparr_page = flare.message == "Success" && !flare.solution.has_clearance();
        if byparr_page && request.request.method() != reqwest::Method::GET {
            let _ = tx.send(InflightOutcome::NotDetected);
            return Err(SourceError::Other(format!(
                "Byparr cannot provide a non-GET response for {host}"
            )));
        }
        if !byparr_page && !flare.message.to_ascii_lowercase().contains("not detected") {
            match self.apply_solution(request, host, &flare.solution) {
                Ok(user_agent) => {
                    let _ = tx.send(InflightOutcome::Bypassed {
                        user_agent: user_agent.clone(),
                    });
                    drop(guard);
                    return self.replay(request, &user_agent).await;
                }
                Err(error) => {
                    let error = SourceError::from(error);
                    let _ = tx.send(InflightOutcome::Failed(error.clone()));
                    drop(guard);
                    return Err(error);
                }
            }
        }
        drop(guard);
        let _ = tx.send(InflightOutcome::NotDetected);
        self.maybe_fallback_response(request, original_response, host, &flare.solution, settings)
            .await
    }

    async fn call_flaresolverr(
        &self,
        request: &OriginRequest,
        host: &str,
        settings: &FlareSolverrSettings,
    ) -> Result<FlareSolverResponse, Error> {
        let timeout_secs = u64::try_from(settings.timeout_secs.max(1)).unwrap_or(60);
        let max_timeout_ms = i64::from(settings.timeout_secs.max(1)).saturating_mul(1000);
        let cookies = stored_cookies_for_solver(&self.cookie_jar, request.request.url());
        let post_data = if request
            .request
            .method()
            .as_str()
            .eq_ignore_ascii_case("POST")
        {
            Some(
                request
                    .request
                    .body()
                    .and_then(reqwest::Body::as_bytes)
                    .map_or_default(|body| String::from_utf8_lossy(body).into_owned()),
            )
        } else {
            None
        };
        let (session, session_ttl_minutes, proxy) = match &settings.socks_proxy {
            Some(proxy_url) => (
                None,
                None,
                Some(FlareSolverProxy {
                    url: proxy_url.clone(),
                }),
            ),
            None => (
                Some(settings.session_name.clone()),
                Some(settings.session_ttl),
                None,
            ),
        };
        let payload = FlareSolverRequest {
            cmd: format!(
                "request.{}",
                request.request.method().as_str().to_ascii_lowercase()
            ),
            url: request.url.clone(),
            max_timeout: Some(max_timeout_ms),
            session,
            session_ttl_minutes,
            cookies: Some(cookies),
            return_only_cookies: Some(!settings.as_response_fallback),
            proxy,
            post_data,
        };
        let endpoint = format!("{}/v1", settings.url.trim_end_matches('/'));
        let _guard = self.solver_lock.lock().await;
        let client = solver_http_client().map_err(|error| Error::SolverRequest {
            host: host.to_owned(),
            error,
        })?;
        let mut builder = client
            .post(&endpoint)
            .timeout(Duration::from_secs(timeout_secs.saturating_add(10)))
            .json(&payload);
        if let Some(proxy_url) = &settings.socks_proxy {
            builder = builder.header("X-Proxy-Server", proxy_url);
        }
        let response = builder.send().await.map_err(|error| Error::SolverRequest {
            host: host.to_owned(),
            error,
        })?;
        if !response.status().is_success() {
            return Err(Error::SolverStatus {
                host: host.to_owned(),
                status: response.status().as_u16(),
            });
        }
        response
            .json::<FlareSolverResponse>()
            .await
            .map_err(|error| Error::SolverResponse {
                host: host.to_owned(),
                error,
            })
    }

    fn apply_solution(
        &self,
        request: &OriginRequest,
        host: &str,
        solution: &FlareSolverSolution,
    ) -> Result<String, Error> {
        if !solution.has_clearance() {
            return Err(Error::MissingClearance {
                host: host.to_owned(),
            });
        }
        self.set_host_user_agent(host, &solution.user_agent);
        store_solution_cookies(&self.cookie_jar, request.request.url(), &solution.cookies);
        Ok(solution.user_agent.clone())
    }

    async fn maybe_fallback_response(
        &self,
        request: &OriginRequest,
        original_response: Response,
        host: &str,
        solution: &FlareSolverSolution,
        settings: &FlareSolverrSettings,
    ) -> Result<Response, SourceError> {
        if settings.as_response_fallback
            && (200..300).contains(&solution.status)
            && let Some(body) = &solution.response
            && !body.trim().is_empty()
            && !is_chrome_image_template(body)
        {
            self.set_host_user_agent(host, &solution.user_agent);
            return Ok(Response {
                code: solution.status,
                url: original_response.url,
                headers: original_response.headers,
                body: body.as_bytes().to_vec(),
            });
        }
        if let Ok(user_agent) = self.apply_solution(request, host, solution) {
            return self.replay(request, &user_agent).await;
        }
        Ok(original_response)
    }
}

#[async_trait::async_trait]
impl Http for HostHttp {
    async fn send(&self, request: Request) -> Result<Response, SourceError> {
        let request = self.prepare(request)?;
        let response = self.send_raw(clone_request(&request.request)?).await?;
        if !is_cloudflare_challenge(&response) {
            return Ok(response);
        }
        let host = request.request.url().host_str().unwrap_or(&request.url);
        let settings = FlareSolverrSettings::from_config(self.config.as_deref());
        if !settings.enabled {
            return Err(SourceError::Other(format!(
                "Cloudflare bypass currently disabled for {host}"
            )));
        }
        self.resolve_cloudflare(&request, response, host, &settings)
            .await
    }
}

async fn wait_inflight(mut rx: watch::Receiver<InflightOutcome>, host: &str) -> InflightOutcome {
    loop {
        let current = rx.borrow_and_update().clone();
        if !matches!(current, InflightOutcome::Pending) {
            return current;
        }
        if rx.changed().await.is_err() {
            return InflightOutcome::Failed(SourceError::Other(format!(
                "Cloudflare bypass cancelled for {host}"
            )));
        }
    }
}

fn is_cloudflare_challenge(response: &Response) -> bool {
    ERROR_CODES.contains(&response.code)
        && response
            .header("server")
            .is_some_and(|server| SERVER_CHECK.contains(&server))
}

fn request_error(error: &reqwest::Error) -> SourceError {
    SourceError::Io {
        host_unreachable: error.is_connect(),
    }
}

fn clone_request(request: &reqwest::Request) -> Result<reqwest::Request, SourceError> {
    request
        .try_clone()
        .ok_or_else(|| SourceError::Other("HTTP request cannot be replayed".to_owned()))
}

fn set_user_agent(request: &mut reqwest::Request, agent: &str) -> Result<(), SourceError> {
    let agent = reqwest::header::HeaderValue::from_str(agent).map_err(|_| SourceError::Io {
        host_unreachable: false,
    })?;
    request
        .headers_mut()
        .insert(reqwest::header::USER_AGENT, agent);
    Ok(())
}

fn cfg_bool(config: Option<&ServerConfig>, key: &str, default: bool) -> bool {
    config
        .and_then(|cfg| cfg.get_json(key))
        .and_then(|value| value.as_bool())
        .unwrap_or(default)
}

fn cfg_str(config: Option<&ServerConfig>, key: &str, default: &str) -> String {
    config
        .and_then(|cfg| cfg.get_json(key))
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_else(|| default.to_owned())
}

fn cfg_i32(config: Option<&ServerConfig>, key: &str, default: i32) -> i32 {
    config
        .and_then(|cfg| cfg.get_json(key))
        .and_then(|value| value.as_i64())
        .and_then(|value| i32::try_from(value).ok())
        .unwrap_or(default)
}

fn build_socks_proxy_url(config: Option<&ServerConfig>) -> Option<String> {
    if !cfg_bool(config, "socksProxyEnabled", false) {
        return None;
    }
    let version = cfg_i32(config, "socksProxyVersion", 5);
    let scheme = match version {
        4 => "socks4",
        5 => "socks5",
        _ => return None,
    };
    let host = cfg_str(config, "socksProxyHost", "");
    let host = host.trim();
    if host.is_empty() {
        return None;
    }
    let port_raw = cfg_str(config, "socksProxyPort", "");
    let port: u16 = port_raw.trim().parse().ok()?;
    if port == 0 {
        return None;
    }
    let parsed = url::Url::parse(&format!("http://{host}/")).ok()?;
    let canonical = parsed.host_str()?;
    let formatted = if canonical.contains(':') && !canonical.starts_with('[') {
        format!("[{canonical}]")
    } else {
        canonical.to_owned()
    };
    Some(format!("{scheme}://{formatted}:{port}"))
}

fn stored_cookies_for_solver(jar: &reqwest::cookie::Jar, url: &url::Url) -> Vec<FlareSolverCookie> {
    let Some(header) = jar.cookies(url) else {
        return Vec::new();
    };
    let Ok(text) = header.to_str() else {
        return Vec::new();
    };
    text.split(';')
        .filter_map(|pair| {
            let (name, value) = pair.trim().split_once('=')?;
            if COOKIE_NAMES.contains(&name) {
                return None;
            }
            Some(FlareSolverCookie {
                name: name.to_owned(),
                value: value.to_owned(),
            })
        })
        .collect()
}

fn format_set_cookie(cookie: &FlareSolverSolutionCookie) -> String {
    let mut parts = vec![format!("{}={}", cookie.name, cookie.value)];
    if cookie.domain.starts_with('.') {
        let domain = cookie.domain.trim_start_matches('.');
        if !domain.is_empty() {
            parts.push(format!("Domain={domain}"));
        }
    }
    if let Some(path) = cookie.path.as_deref().filter(|path| !path.is_empty()) {
        parts.push(format!("Path={path}"));
    }
    if cookie.http_only == Some(true) {
        parts.push("HttpOnly".to_owned());
    }
    if cookie.secure == Some(true) {
        parts.push("Secure".to_owned());
    }
    if let Some(expires) = cookie
        .expires
        .filter(|value| value.is_finite() && *value > 0.0)
        && let Ok(secs) = format!("{:.0}", expires.trunc()).parse::<i64>()
        && let Some(dt) = chrono::DateTime::from_timestamp(secs, 0)
    {
        parts.push(format!(
            "Expires={}",
            dt.format("%a, %d %b %Y %H:%M:%S GMT")
        ));
    }
    if let Some(same_site) = cookie
        .same_site
        .as_deref()
        .filter(|value| !value.is_empty())
    {
        parts.push(format!("SameSite={same_site}"));
    }
    parts.join("; ")
}

fn store_solution_cookies(
    jar: &reqwest::cookie::Jar,
    original_url: &url::Url,
    cookies: &[FlareSolverSolutionCookie],
) {
    for cookie in cookies {
        let clean_domain = cookie.domain.trim_start_matches('.');
        let scheme = if cookie.secure == Some(true) {
            "https"
        } else {
            original_url.scheme()
        };
        let cookie_url = if clean_domain.is_empty() {
            original_url.clone()
        } else {
            let formatted_host = if clean_domain.contains(':') && !clean_domain.starts_with('[') {
                format!("[{clean_domain}]")
            } else {
                clean_domain.to_owned()
            };
            url::Url::parse(&format!("{scheme}://{formatted_host}/"))
                .unwrap_or_else(|_| original_url.clone())
        };
        jar.add_cookie_str(&format_set_cookie(cookie), &cookie_url);
    }
}

fn is_chrome_image_template(html: &str) -> bool {
    let mut rest = html;
    while let Some(start) = rest.find("<title>") {
        let after_open = &rest[start + "<title>".len()..];
        let Some(end) = after_open.find("</title>") else {
            break;
        };
        let title = &after_open[..end];
        if !title.contains(['\n', '\r'])
            && let Some(before_paren) = title.strip_suffix(')')
            && let Some((_, dims)) = before_paren.rsplit_once(" (")
            && let Some((w, h)) = dims.split_once('×')
            && !w.is_empty()
            && !h.is_empty()
            && w.bytes().all(|byte| byte.is_ascii_digit())
            && h.bytes().all(|byte| byte.is_ascii_digit())
        {
            return true;
        }
        rest = &after_open[end + "</title>".len()..];
    }
    false
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode, header};
    use axum::response::IntoResponse;
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use serde_json::{Value, json};
    use suwayomi_source_api::{Http, Request, SourceError};

    use super::{HostHttp, is_chrome_image_template};
    use suwayomi_config::ServerConfig;

    const SOLVER_UA: &str = "FlareSolverrTestAgent/1.0";
    const CLEARANCE_VALUE: &str = "solved_token_123";

    #[derive(Clone, Copy)]
    enum SolverMode {
        Solve,
        NotDetected,
        Byparr,
        Empty,
        Failure,
    }

    struct MockState {
        mode: SolverMode,
        solver_delay: Duration,
        solver_calls: AtomicUsize,
        site_calls: AtomicUsize,
        last_solver_body: Mutex<Option<Value>>,
    }

    async fn site_handler(
        State(state): State<Arc<MockState>>,
        headers: HeaderMap,
    ) -> impl IntoResponse {
        state.site_calls.fetch_add(1, Ordering::SeqCst);
        let ua_ok = headers
            .get(header::USER_AGENT)
            .and_then(|value| value.to_str().ok())
            == Some(SOLVER_UA);
        let cookie_ok = headers
            .get(header::COOKIE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|cookie| cookie.contains(&format!("cf_clearance={CLEARANCE_VALUE}")));
        if ua_ok && cookie_ok {
            (StatusCode::OK, [(header::SERVER, "cloudflare")], "unlocked").into_response()
        } else {
            (
                StatusCode::FORBIDDEN,
                [(header::SERVER, "cloudflare")],
                "cf-challenge",
            )
                .into_response()
        }
    }

    async fn solver_handler(
        State(state): State<Arc<MockState>>,
        Json(body): Json<Value>,
    ) -> impl IntoResponse {
        state.solver_calls.fetch_add(1, Ordering::SeqCst);
        *state.last_solver_body.lock().unwrap() = Some(body.clone());
        if !state.solver_delay.is_zero() {
            tokio::time::sleep(state.solver_delay).await;
        }
        let target_url = body
            .get("url")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        match state.mode {
            SolverMode::Solve => Json(json!({
                "status": "ok",
                "message": "Challenge solved!",
                "startTimestamp": 1,
                "endTimestamp": 2,
                "version": "3.0.0",
                "solution": {
                    "url": target_url,
                    "status": 200,
                    "response": "<html>solved</html>",
                    "userAgent": SOLVER_UA,
                    "cookies": [
                        {
                            "name": "cf_clearance",
                            "value": CLEARANCE_VALUE,
                            "domain": "127.0.0.1",
                            "path": "/"
                        }
                    ]
                }
            })),
            mode => Json(json!({
                "status": if matches!(mode, SolverMode::Failure) { "error" } else { "ok" },
                "message": if matches!(mode, SolverMode::NotDetected) { "Challenge not detected!" } else { "Success" },
                "startTimestamp": 1,
                "endTimestamp": 2,
                "version": "3.0.0",
                "solution": {
                    "url": target_url,
                    "status": 200,
                    "response": if matches!(mode, SolverMode::Empty) { " " } else { "fallback-body" },
                    "userAgent": SOLVER_UA,
                    "cookies": []
                }
            })),
        }
    }

    async fn start_mock_server(
        mode: SolverMode,
        solver_delay: Duration,
    ) -> (String, Arc<MockState>) {
        let state = Arc::new(MockState {
            mode,
            solver_delay,
            solver_calls: AtomicUsize::new(0),
            site_calls: AtomicUsize::new(0),
            last_solver_body: Mutex::new(None),
        });
        let router = Router::new()
            .route("/protected", get(site_handler).post(site_handler))
            .route("/v1", post(solver_handler))
            .with_state(Arc::clone(&state));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        (format!("http://{addr}"), state)
    }

    fn temp_config() -> (Arc<ServerConfig>, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("host-http-cf-{}", uuid::Uuid::new_v4()));
        let config = Arc::new(ServerConfig::open(&dir, HashMap::new()).unwrap());
        (config, dir)
    }

    #[tokio::test]
    async fn disabled_returns_error_with_host() {
        let (base_url, state) = start_mock_server(SolverMode::Solve, Duration::ZERO).await;
        let (config, dir) = temp_config();
        let http = HostHttp::with_config("InitialAgent/1.0", Some(config)).unwrap();
        let err = http
            .send(Request::get(format!("{base_url}/protected")))
            .await
            .unwrap_err();
        match err {
            SourceError::Other(message) => {
                assert!(message.contains("Cloudflare bypass currently disabled"));
                assert!(message.contains("127.0.0.1"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
        assert_eq!(state.solver_calls.load(Ordering::SeqCst), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn solved_challenge_stores_cookie_and_user_agent_and_replays() {
        let (base_url, state) = start_mock_server(SolverMode::Solve, Duration::ZERO).await;
        let (config, dir) = temp_config();
        config.set("flareSolverrEnabled", &json!(true)).unwrap();
        config.set("flareSolverrUrl", &json!(base_url)).unwrap();
        config.set("flareSolverrTimeout", &json!(45)).unwrap();
        config
            .set("flareSolverrSessionName", &json!("test-session"))
            .unwrap();
        config.set("flareSolverrSessionTtl", &json!(20)).unwrap();

        let http = HostHttp::with_config("InitialAgent/1.0", Some(config)).unwrap();
        let first = http
            .send(Request::get(format!("{base_url}/protected")))
            .await
            .unwrap();
        assert_eq!(first.code, 200);
        assert_eq!(first.text(), "unlocked");
        assert_eq!(state.solver_calls.load(Ordering::SeqCst), 1);
        assert_eq!(state.site_calls.load(Ordering::SeqCst), 2);

        let solver_body = state.last_solver_body.lock().unwrap().clone().unwrap();
        assert_eq!(solver_body["cmd"], json!("request.get"));
        assert_eq!(solver_body["maxTimeout"], json!(45_000));
        assert_eq!(solver_body["session"], json!("test-session"));
        assert_eq!(solver_body["session_ttl_minutes"], json!(20));
        assert_eq!(solver_body["returnOnlyCookies"], json!(true));

        let second = http
            .send(Request::get(format!("{base_url}/protected")))
            .await
            .unwrap();
        assert_eq!(second.code, 200);
        assert_eq!(second.text(), "unlocked");
        assert_eq!(state.solver_calls.load(Ordering::SeqCst), 1);
        assert_eq!(state.site_calls.load(Ordering::SeqCst), 3);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn concurrent_requests_share_single_solve() {
        let (base_url, state) =
            start_mock_server(SolverMode::Solve, Duration::from_millis(80)).await;
        let (config, dir) = temp_config();
        config.set("flareSolverrEnabled", &json!(true)).unwrap();
        config.set("flareSolverrUrl", &json!(base_url)).unwrap();

        let http = Arc::new(HostHttp::with_config("InitialAgent/1.0", Some(config)).unwrap());
        let url = format!("{base_url}/protected");
        let (first, second) = tokio::join!(
            http.send(Request::get(url.clone())),
            http.send(Request::get(url)),
        );
        let first = first.unwrap();
        let second = second.unwrap();
        assert_eq!(first.code, 200);
        assert_eq!(first.text(), "unlocked");
        assert_eq!(second.code, 200);
        assert_eq!(second.text(), "unlocked");
        assert_eq!(state.solver_calls.load(Ordering::SeqCst), 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn byparr_fallback_requires_a_successful_nonempty_get() {
        for (mode, fallback, post, expected) in [
            (SolverMode::Byparr, true, false, 200),
            (SolverMode::Byparr, false, false, 403),
            (SolverMode::Byparr, true, true, 0),
            (SolverMode::Empty, true, false, 403),
            (SolverMode::Failure, true, false, 0),
        ] {
            let (base_url, state) = start_mock_server(mode, Duration::ZERO).await;
            let (config, dir) = temp_config();
            config.set("flareSolverrEnabled", &json!(true)).unwrap();
            config.set("flareSolverrUrl", &json!(base_url)).unwrap();
            config
                .set("flareSolverrAsResponseFallback", &json!(fallback))
                .unwrap();
            let http = HostHttp::with_config("InitialAgent/1.0", Some(config)).unwrap();
            let url = format!("{base_url}/protected");
            let request = if post {
                Request::post(url, b"a=b".to_vec())
            } else {
                Request::get(url)
            };
            let result = http.send(request).await;
            if expected == 0 {
                assert!(result.is_err());
            } else {
                let response = result.unwrap();
                assert_eq!(response.code, expected);
                assert_eq!(
                    response.text(),
                    if expected == 200 {
                        "fallback-body"
                    } else {
                        "cf-challenge"
                    }
                );
            }
            assert_eq!(state.solver_calls.load(Ordering::SeqCst), 1);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[tokio::test]
    async fn not_detected_fallback_returns_solver_body_when_enabled() {
        let (base_url, state) = start_mock_server(SolverMode::NotDetected, Duration::ZERO).await;
        let (config, dir) = temp_config();
        config.set("flareSolverrEnabled", &json!(true)).unwrap();
        config.set("flareSolverrUrl", &json!(base_url)).unwrap();
        config
            .set("flareSolverrAsResponseFallback", &json!(true))
            .unwrap();

        let http = HostHttp::with_config("InitialAgent/1.0", Some(config)).unwrap();
        let response = http
            .send(Request::get(format!("{base_url}/protected")))
            .await
            .unwrap();
        assert_eq!(response.code, 200);
        assert_eq!(response.text(), "fallback-body");
        let solver_body = state.last_solver_body.lock().unwrap().clone().unwrap();
        assert_eq!(solver_body["returnOnlyCookies"], json!(false));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn not_detected_returns_original_response_when_fallback_disabled() {
        let (base_url, state) = start_mock_server(SolverMode::NotDetected, Duration::ZERO).await;
        let (config, dir) = temp_config();
        config.set("flareSolverrEnabled", &json!(true)).unwrap();
        config.set("flareSolverrUrl", &json!(base_url)).unwrap();
        config
            .set("flareSolverrAsResponseFallback", &json!(false))
            .unwrap();

        let http = HostHttp::with_config("InitialAgent/1.0", Some(config)).unwrap();
        let response = http
            .send(Request::get(format!("{base_url}/protected")))
            .await
            .unwrap();
        assert_eq!(response.code, 403);
        assert_eq!(response.text(), "cf-challenge");
        let solver_body = state.last_solver_body.lock().unwrap().clone().unwrap();
        assert_eq!(solver_body["returnOnlyCookies"], json!(true));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn runtime_config_change_takes_effect_on_next_challenge() {
        let (base_url, state) = start_mock_server(SolverMode::Solve, Duration::ZERO).await;
        let (config, dir) = temp_config();
        config.set("flareSolverrUrl", &json!(base_url)).unwrap();

        let http = HostHttp::with_config("InitialAgent/1.0", Some(Arc::clone(&config))).unwrap();
        let err = http
            .send(Request::get(format!("{base_url}/protected")))
            .await
            .unwrap_err();
        assert!(matches!(err, SourceError::Other(msg) if msg.contains("disabled")));
        assert_eq!(state.solver_calls.load(Ordering::SeqCst), 0);

        config.set("flareSolverrEnabled", &json!(true)).unwrap();
        let ok = http
            .send(Request::get(format!("{base_url}/protected")))
            .await
            .unwrap();
        assert_eq!(ok.code, 200);
        assert_eq!(ok.text(), "unlocked");
        assert_eq!(state.solver_calls.load(Ordering::SeqCst), 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn chrome_image_template_detection() {
        assert!(is_chrome_image_template(
            "<html><head><title>page.jpg (800×1200)</title></head></html>"
        ));
        assert!(!is_chrome_image_template(
            "<html><head><title>Normal Page</title></head></html>"
        ));
    }
}
