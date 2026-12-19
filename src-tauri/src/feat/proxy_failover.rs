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
    sync::Once,
    time::Duration,
};
use tauri_plugin_mihomo::models::{Proxy, ProxyType, VehicleType};
use tokio::time::Instant;

const CHECK_INTERVAL: Duration = Duration::from_secs(30);
/// Selected nodes are still being put back for this long after a reload, and a switch would cancel that.
const RELOAD_SETTLE: Duration = Duration::from_secs(35);
/// Bounds whole-group measurements while nothing in the group recovers, as during a network outage.
const MEASURE_COOLDOWN: Duration = Duration::from_secs(300);
const DEFAULT_TEST_URL: &str = "http://cp.cloudflare.com/generate_204";
const DEFAULT_TIMEOUT_MS: i16 = 10_000;

/// Failures seen in the last round. They only confirm a failure observed on the same Core session.
struct Round {
    session: Session,
    failures: HashSet<(String, String)>,
    measured: HashMap<(String, String), Instant>,
}

static LAST_ROUND: Mutex<Option<Round>> = Mutex::new(None);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Session {
    generation: u64,
    updated: Option<std::time::Instant>,
}

impl Session {
    pub(super) async fn current() -> Option<Self> {
        if !Config::verge()
            .await
            .data_arc()
            .auto_switch_failed_node
            .unwrap_or(false)
            || Config::clash()
                .await
                .data_arc()
                .get_mode()
                .is_some_and(|mode| mode != "rule")
        {
            return None;
        }
        let core = CoreManager::global();
        let generation = core.current_core_readiness_generation()?;
        let updated = core.get_last_update().map(|time| *time);
        if updated.is_some_and(|last| last.elapsed() < RELOAD_SETTLE) {
            return None;
        }
        Some(Self { generation, updated })
    }
}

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
    let previous = LAST_ROUND.lock().take();
    let Some(session) = Session::current().await else {
        return;
    };
    let mihomo = Handle::mihomo();
    let (Ok(snapshot), Ok(rules)) = tokio::join!(mihomo.get_proxies(), mihomo.get_rules()) else {
        return;
    };
    let mut proxies = snapshot.proxies;
    let has_providers = proxies
        .values()
        .flat_map(|proxy| proxy.all.iter().flatten())
        .any(|name| !proxies.contains_key(name));
    let groups: Vec<_> = proxies
        .extract_if(|_, proxy| proxy.all.is_some())
        .map(|(_, group)| group)
        .collect();
    let candidates = profile::failover_candidates(&groups, &rules.rules);
    if candidates.is_empty() {
        return;
    }

    // Provider nodes are absent from /proxies. Probe them through their selector so
    // identical names in different providers still use the group's actual route.
    if has_providers && let Ok(providers) = mihomo.get_proxy_providers().await {
        for provider in providers
            .providers
            .into_values()
            .filter(|p| p.vehicle_type != VehicleType::Compatible)
        {
            for proxy in provider.proxies {
                if !is_node(&proxy.name, &proxy.proxy_type) {
                    proxies.insert(proxy.name.clone(), proxy);
                } else {
                    proxies.entry(proxy.name.clone()).or_insert(proxy);
                }
            }
        }
    }
    let verge = Config::verge().await.data_arc();
    let url = test_url(verge.default_latency_test.as_deref());
    let timeout = verge
        .default_latency_timeout
        .filter(|ms| *ms > 0)
        .unwrap_or(DEFAULT_TIMEOUT_MS) as u32;
    let mut probes = HashMap::new();
    let mut failures = HashSet::new();
    for (group, node) in candidates {
        let Some(target) = probe_target(&proxies, &group, &node) else {
            continue;
        };
        let failed = match probes.entry(target.to_owned()) {
            std::collections::hash_map::Entry::Occupied(entry) => *entry.get(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let delay = mihomo.delay_proxy_by_name(target, &url, timeout).await;
                *entry.insert(delay.is_ok_and(|result| result.delay == 0))
            }
        };
        if failed {
            failures.insert((group, node));
        }
    }
    let mut round = Round {
        session,
        failures,
        measured: HashMap::new(),
    };
    if let Some(previous) = previous.filter(|round| round.session == session) {
        round.measured = previous.measured;
        round
            .measured
            .retain(|key, at| round.failures.contains(key) && at.elapsed() < MEASURE_COOLDOWN);
        for key @ (group, node) in round.failures.intersection(&previous.failures) {
            if round.measured.contains_key(key) {
                continue;
            }
            if Session::current().await != Some(session) {
                return;
            }
            round.measured.insert(key.clone(), Instant::now());
            let Ok(delays) = mihomo.delay_group(group, &url, timeout).await else {
                continue;
            };
            let Some(replacement) = pick_replacement(&delays, &proxies, node) else {
                continue;
            };
            match profile::switch_failed_node(group, node, replacement, session).await {
                Ok(true) => logging!(
                    info,
                    Type::Core,
                    "node {node} in group {group} failed twice; switched to {replacement}"
                ),
                Ok(false) => {}
                Err(error) => logging!(
                    warn,
                    Type::Core,
                    "switching {group} from {node} to {replacement} failed: {error:#}"
                ),
            }
        }
    }
    *LAST_ROUND.lock() = Some(round);
}

fn probe_target<'a>(proxies: &HashMap<String, Proxy>, group: &'a str, node: &'a str) -> Option<&'a str> {
    let proxy = proxies.get(node)?;
    is_node(node, &proxy.proxy_type).then_some(if proxy.provider_name.is_empty() { node } else { group })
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
    fn probes_only_real_nodes_and_uses_the_selector_for_provider_nodes() -> anyhow::Result<()> {
        let proxies: Proxies = serde_yaml_ng::from_str(
            "
proxies:
  Block: { name: Block, type: Reject }
  Local: { name: Local, type: Http }
  Remote: { name: Remote, type: Http, provider-name: sub }
",
        )?;
        assert_eq!(probe_target(&proxies.proxies, "G", "Block"), None);
        assert_eq!(probe_target(&proxies.proxies, "G", "Local"), Some("Local"));
        assert_eq!(probe_target(&proxies.proxies, "G", "Remote"), Some("G"));
        Ok(())
    }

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
