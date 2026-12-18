use crate::{
    config::Config,
    core::{CoreManager, handle::Handle},
    enhance::proxy_chain::PREFIX,
    feat::profile,
    process::AsyncHandler,
};
use clash_verge_logging::{Type, logging};
use clash_verge_task::scheduled_task::{self, Next, ScheduledTask};
use parking_lot::Mutex;
use std::{
    collections::{HashMap, HashSet},
    sync::{LazyLock, Once},
    time::Duration,
};
use tauri_plugin_mihomo::{Mihomo, models::Proxy, models::ProxyType};
use tokio::time::Instant;

const CHECK_INTERVAL: Duration = Duration::from_secs(30);
/// Selected nodes are still being put back for this long after a reload, and a switch would cancel that.
const RELOAD_SETTLE: Duration = Duration::from_secs(35);
/// Bounds whole-group measurements while nothing in the group recovers, as during a network outage.
const MEASURE_COOLDOWN: Duration = Duration::from_secs(300);
const DEFAULT_TEST_URL: &str = "http://cp.cloudflare.com/generate_204";
const DEFAULT_TIMEOUT_MS: i16 = 10_000;

/// Failures seen in the last round. They only confirm a failure observed on the same Core session.
#[derive(Default)]
struct Round {
    generation: u64,
    failures: HashSet<(String, String)>,
}

static LAST_ROUND: Mutex<Option<Round>> = Mutex::new(None);
static MEASURED: LazyLock<Mutex<HashMap<(String, String), Instant>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

#[derive(Default)]
struct FailoverSchedule {
    due: Option<Instant>,
}

impl ScheduledTask for FailoverSchedule {
    type Input = ();
    type Work = ();
    type Output = ();

    fn on_input(&mut self, _input: (), _now: Instant) {}

    fn next(&mut self, now: Instant) -> Next<()> {
        let due = *self.due.get_or_insert_with(|| now + CHECK_INTERVAL);
        if due <= now {
            self.due = None;
            Next::Run(())
        } else {
            Next::At(due)
        }
    }

    fn finished(&mut self, _work: (), result: std::thread::Result<()>, now: Instant) {
        // A whole interval after completion, so a slow round is not due again at once.
        self.due = Some(now + CHECK_INTERVAL);
        if result.is_err() {
            logging!(error, Type::Core, "proxy failover check panicked");
        }
    }
}

static INIT: Once = Once::new();

pub(crate) fn init() {
    INIT.call_once(|| {
        let (_, driver) = scheduled_task::new(FailoverSchedule::default(), |_| check());
        AsyncHandler::spawn(move || driver);
    });
}

async fn check() {
    let (enabled, configured_url, configured_timeout) = {
        let verge = Config::verge().await.data_arc();
        (
            verge.auto_switch_failed_node.unwrap_or(false),
            verge.default_latency_test.clone(),
            verge.default_latency_timeout,
        )
    };
    if !enabled
        || !Config::clash()
            .await
            .data_arc()
            .get_mode()
            .is_none_or(|mode| mode == "rule")
    {
        return;
    }
    let core = CoreManager::global();
    let Some(generation) = core.current_core_readiness_generation() else {
        return;
    };
    if core
        .get_last_update()
        .is_some_and(|last| last.elapsed() < RELOAD_SETTLE)
    {
        *LAST_ROUND.lock() = None;
        return;
    }

    let mihomo = Handle::mihomo();
    let (groups, rules) = match (mihomo.get_groups().await, mihomo.get_rules().await) {
        (Ok(groups), Ok(rules)) => (groups, rules),
        _ => {
            // Nothing observed this round may confirm a later failure.
            *LAST_ROUND.lock() = None;
            return;
        }
    };
    let url = test_url(configured_url.as_deref());
    let timeout = configured_timeout.filter(|ms| *ms > 0).unwrap_or(DEFAULT_TIMEOUT_MS) as u32;

    let candidates = profile::failover_candidates(&groups.proxies, &rules.rules);
    let mut alive = HashMap::new();
    for (_, node) in &candidates {
        if !alive.contains_key(node.as_str()) {
            alive.insert(node.as_str(), is_alive(mihomo, node, &url, timeout).await);
        }
    }
    let failures: HashSet<_> = candidates
        .iter()
        .filter(|(_, node)| !alive[node.as_str()])
        .cloned()
        .collect();
    let confirmed: Vec<_> = {
        let previous = LAST_ROUND.lock();
        failures
            .iter()
            .filter(|key| {
                previous
                    .as_ref()
                    .is_some_and(|round| round.generation == generation && round.failures.contains(key))
            })
            .cloned()
            .collect()
    };
    MEASURED.lock().retain(|key, _| failures.contains(key));
    *LAST_ROUND.lock() = Some(Round { generation, failures });

    for (group, node) in confirmed {
        let key = (group.clone(), node.clone());
        let on_cooldown = MEASURED
            .lock()
            .get(&key)
            .is_some_and(|at| at.elapsed() < MEASURE_COOLDOWN);
        if on_cooldown {
            continue;
        }
        MEASURED.lock().insert(key, Instant::now());
        failover(mihomo, &group, &node, &url, timeout).await;
    }
}

async fn is_alive(mihomo: &'static Mihomo, node: &str, url: &str, timeout: u32) -> bool {
    matches!(mihomo.delay_proxy_by_name(node, url, timeout).await, Ok(result) if result.delay > 0)
}

async fn failover(mihomo: &'static Mihomo, group: &str, node: &str, url: &str, timeout: u32) {
    let Ok(delays) = mihomo.delay_group(group, url, timeout).await else {
        return;
    };
    let Ok(proxies) = mihomo.get_proxies().await else {
        return;
    };
    let Some(replacement) = pick_replacement(&delays, &proxies.proxies, node) else {
        logging!(
            debug,
            Type::Core,
            "node {node} in group {group} failed twice; no other node answered"
        );
        return;
    };
    match profile::switch_failed_node(group, node, replacement).await {
        Ok(true) => logging!(
            info,
            Type::Core,
            "node {node} in group {group} failed twice; switched to {replacement}"
        ),
        Ok(false) => {}
        Err(error) => {
            logging!(
                warn,
                Type::Core,
                "node {node} in group {group} failed twice; switching to {replacement} failed: {error:#}"
            )
        }
    }
}

/// The latency test URL from settings, when it is an http(s) URL; the default shown in settings otherwise.
fn test_url(configured: Option<&str>) -> String {
    let configured = configured.map(str::trim).filter(|url| {
        reqwest::Url::parse(url).is_ok_and(|parsed| matches!(parsed.scheme(), "http" | "https") && parsed.has_host())
    });
    configured.map_or_else(|| DEFAULT_TEST_URL.to_owned(), str::to_owned)
}

/// Lowest-delay real node other than `failed`. Built-ins and groups are not replacements: direct
/// adapters would answer fastest while taking traffic past the proxy, and a chain's route is its owner's choice.
fn pick_replacement<'a>(
    delays: &'a HashMap<String, u32>,
    proxies: &'a HashMap<String, Proxy>,
    failed: &str,
) -> Option<&'a str> {
    delays
        .iter()
        .filter(|(name, delay)| name.as_str() != failed && **delay > 0)
        .filter(|(name, _)| {
            proxies
                .get(*name)
                .is_some_and(|proxy| is_node(name.as_str(), &proxy.proxy_type))
        })
        .min_by_key(|(_, delay)| **delay)
        .map(|(name, _)| name.as_str())
}

fn is_node(name: &str, proxy_type: &ProxyType) -> bool {
    !name.starts_with(PREFIX)
        && !matches!(
            proxy_type,
            ProxyType::Direct
                | ProxyType::Reject
                | ProxyType::RejectDrop
                | ProxyType::Compatible
                | ProxyType::Pass
                | ProxyType::PassRule
                | ProxyType::Dns
                | ProxyType::Selector
                | ProxyType::Fallback
                | ProxyType::URLTest
                | ProxyType::LoadBalance
                | ProxyType::Unknown(_)
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tauri_plugin_mihomo::models::Proxies;

    #[test]
    fn replacement_is_the_fastest_real_node() -> anyhow::Result<()> {
        let proxies: Proxies = serde_yaml_ng::from_str(
            r#"
proxies:
  DIRECT: { name: DIRECT, type: Direct }
  Custom: { name: Custom, type: Direct }
  Auto: { name: Auto, type: URLTest }
  "🔗\u2009A → B 〔G〕": { name: chain, type: Trojan }
  Fast: { name: Fast, type: Shadowsocks }
  Slow: { name: Slow, type: Trojan }
  Failed: { name: Failed, type: Trojan }
"#,
        )?;
        let delays = serde_json::from_str(
            r#"{"DIRECT":1,"Custom":2,"Auto":3,"🔗\u2009A → B 〔G〕":4,"Failed":5,"Fast":40,"Slow":300}"#,
        )?;

        assert_eq!(pick_replacement(&delays, &proxies.proxies, "Failed"), Some("Fast"));
        Ok(())
    }

    #[test]
    fn test_url_falls_back_to_the_default_shown_in_settings() {
        assert_eq!(
            test_url(Some(" https://example.com/generate_204 ")),
            "https://example.com/generate_204"
        );
        assert_eq!(test_url(Some("ftp://example.com")), DEFAULT_TEST_URL);
        assert_eq!(test_url(Some("")), DEFAULT_TEST_URL);
        assert_eq!(test_url(None), DEFAULT_TEST_URL);
    }
}
