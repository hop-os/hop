//! Gezondheidscontroles en backoff als pure functies over waarden.
//!
//! Bezit de fase en de teller per taak ([`Check`]). De probe zelf doet de
//! executor (de probe-thread van de daemon, de probe-taak op HopOS); hier
//! komt alleen de uitkomst binnen.

use types::{CheckType, HealthCheck, Map, Nanos, Task, Time};

use crate::action::{Outcome, Probe};
use crate::{DEFAULT_BOOT_TIMEOUT, DEFAULT_FAILURE_THRESHOLD, MAX_RESTART_DELAY};

/// De gezondheidstoestand van één taak.
///
/// Twee fasen, zoals de watchdog van HopOS (O1; Derek 22-12: "eerst een boot
/// time-out en daarna de echte guard"): tot het eerste goede antwoord telt
/// alleen `initial_timeout`, en pas daarna `failure_threshold`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Check {
    /// Opeenvolgende mislukte controles na het eerste goede antwoord.
    pub(crate) fail_count: u32,
    /// Wanneer de vorige controle was (voor de mtime-vergelijking van een file-check).
    pub(crate) last_check: Time,
    /// Of er een goed antwoord was: de opstartfase is voorbij en "started" gemeld.
    pub(crate) booted: bool,
    /// Wanneer de opstartfase begon; `None` tot de eerste controle. Niet de
    /// start van de taak: een herstarte Hop neemt taken over die al lang
    /// draaien, en geeft die dezelfde tijd.
    pub(crate) since: Option<Nanos>,
    /// Er loopt een controle: hoogstens één tegelijk per taak.
    pub(crate) asked: bool,
    /// Wanneer de volgende controle mag (`interval`).
    pub(crate) next: Nanos,
}

impl Check {
    /// Of er nu een controle mag; zo ja, dan loopt hij vanaf hier.
    pub(crate) fn ask(&mut self, now: Nanos, hc: &HealthCheck) -> bool {
        if self.asked || now < self.next {
            return false;
        }
        self.asked = true;
        self.next = now.saturating_add(hc.interval);
        self.since.get_or_insert(now);
        true
    }
}

/// Wat een controle betekent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// Niets te doen: gezond, of nog binnen de opstarttijd of de drempel.
    Fine,
    /// Het eerste goede antwoord: klaar voor verkeer.
    Booted,
    /// Omgevallen: de opstarttijd is om, of de drempel is bereikt.
    Fallen,
}

/// Bouwt de probe voor een taak, of `Err(())` als de genoemde poort er niet is.
///
/// Een ontbrekende poort is een mislukte controle, geen fout van de agent.
pub(crate) fn probe_for(
    task: &Task,
    hc: &HealthCheck,
    default_timeout: Nanos,
) -> Result<Probe, ()> {
    let timeout = if hc.timeout > 0 {
        hc.timeout
    } else {
        default_timeout
    };
    let kind = hc.kind.unwrap_or(CheckType::Http);
    if kind == CheckType::File {
        return types::try_string(&hc.path)
            .map(|path| Probe::File { path })
            .map_err(|_| ());
    }
    let port = named_port(&task.ports, &hc.port).ok_or(())?;
    match kind {
        CheckType::Tcp => Ok(Probe::Tcp { port, timeout }),
        _ => types::try_string(&hc.path)
            .map(|path| Probe::Http {
                port,
                path,
                timeout,
            })
            .map_err(|_| ()),
    }
}

/// De poort met naam `name` (leeg = "http").
fn named_port(ports: &Map<u16>, name: &str) -> Option<u16> {
    let name = if name.is_empty() { "http" } else { name };
    ports.get(name).copied()
}

/// Of een uitkomst gezond is, gegeven de vorige controle.
pub(crate) fn is_healthy(outcome: Outcome, check: &Check) -> bool {
    match outcome {
        Outcome::Http(Some(status)) => (200..400).contains(&status),
        Outcome::Http(None) => false,
        Outcome::Tcp(connected) => connected,
        Outcome::Skipped => false,
        Outcome::File(None) => false,
        // De eerste controle: bestaan is gezond. Daarna moet hij veranderd zijn.
        Outcome::File(Some(mtime)) => check.last_check.is_zero() || mtime > check.last_check,
    }
}

/// Verwerkt een controle volgens de fase van de taak ([`Check`]).
pub(crate) fn apply(check: &mut Check, healthy: bool, now: Nanos, hc: &HealthCheck) -> Verdict {
    check.last_check = Time(now);
    if healthy {
        check.fail_count = 0;
        return if core::mem::replace(&mut check.booted, true) {
            Verdict::Fine
        } else {
            Verdict::Booted
        };
    }
    let fallen = if check.booted {
        check.fail_count = check.fail_count.saturating_add(1);
        let threshold = u32::try_from(hc.failure_threshold)
            .ok()
            .filter(|t| *t > 0)
            .unwrap_or(DEFAULT_FAILURE_THRESHOLD);
        check.fail_count >= threshold
    } else {
        let boot = if hc.initial_timeout > 0 {
            hc.initial_timeout
        } else {
            DEFAULT_BOOT_TIMEOUT
        };
        now.saturating_sub(*check.since.get_or_insert(now)) >= boot
    };
    if fallen {
        Verdict::Fallen
    } else {
        Verdict::Fine
    }
}

/// De wachttijd vóór herstart nummer `count`, met jitter uit `rand`.
///
/// Verzadigt vóór het schuiven, zodat een groot of onbeperkt aantal herstarts
/// nooit overloopt naar een wachttijd van nul of minder (een strakke lus).
/// De basis is 1 s, 2 s, 4 s, 8 s, 16 s, daarna 30 s; de jitter trekt uit de
/// bovenste helft, zodat een kudde herstarts uiteenvalt maar nooit sneller
/// wordt dan de helft.
pub(crate) fn restart_delay(count: i64, rand: u64) -> Nanos {
    if count <= 0 {
        return 0;
    }
    let base = if count <= 5 {
        let shift = u32::try_from(count - 1).unwrap_or(0);
        types::time::SECOND << shift
    } else {
        MAX_RESTART_DELAY
    };
    let half = base / 2;
    let delay = half.saturating_add(rand % half.saturating_add(1));
    delay.clamp(1, MAX_RESTART_DELAY)
}
