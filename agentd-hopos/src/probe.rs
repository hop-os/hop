//! De probe-taak: de gezondheidscontroles van de taken op deze node, naast de eigenaar.
//!
//! De regels (wanneer, hoe vaak, wat een misser betekent) zijn die van de
//! agent (`agent::Action::Probe`), dezelfde als op de host; hier staat
//! alleen de aanroep. De eigenaar geeft een [`ProbeJob`] in de rij en krijgt
//! de uitkomst als [`Mail::Probed`] terug: een app die niet antwoordt, houdt
//! zo nooit de lus van Hop op (de canary van de kern dialt zijn agent-poort).
//!
//! Eén controle tegelijk, zoals de probe-thread van de daemon, en elke
//! controle binnen zijn termijn: verbinden, vragen en de kop van het
//! antwoord samen. Een app die hangt, vertraagt de controle van een buurman
//! hoogstens die termijn, en een late controle is geen misser. Zonder job met
//! een `health_check` wacht de taak op zijn rij en kost ze niets.

use alloc::format;
use alloc::string::String;
use core::future::{Future, poll_fn};
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;

use agent::{Outcome, Probe};
use sync::mpsc::Mailbox;

use crate::client::{Client, Req};
use crate::fetch::{Connect, Resolve};
use crate::mail::{Inbox, Mail, Nap, deliver};

/// Hoeveel controles er wachten. Hoogstens één per taak; past er een niet,
/// dan slaat hij een ronde over ([`Outcome::Skipped`]).
pub const PROBE_Q: usize = 32;

/// De rij naar de probe-taak.
pub type ProbeQueue = Mailbox<ProbeJob, PROBE_Q>;

/// Eén controle van een taak op deze node.
#[derive(Debug, PartialEq, Eq)]
pub struct ProbeJob {
    /// De taak.
    pub task_id: String,
    /// Het adres van zijn slot op het slot-LAN.
    pub ip: [u8; 4],
    /// Wat er gecontroleerd wordt.
    pub probe: Probe,
}

/// De eerste van `work` en `limit`; `None` als de termijn eerst om is.
async fn within<T>(work: impl Future<Output = T>, limit: impl Future<Output = ()>) -> Option<T> {
    let mut work = pin!(work);
    let mut limit = pin!(limit);
    poll_fn(|cx| {
        if let Poll::Ready(t) = work.as_mut().poll(cx) {
            return Poll::Ready(Some(t));
        }
        limit.as_mut().poll(cx).map(|()| None)
    })
    .await
}

/// Voert één controle uit, binnen zijn termijn.
pub async fn check<C: Connect, R: Resolve, N: Nap>(
    client: &mut Client<C, R>,
    ip: [u8; 4],
    probe: &Probe,
    nap: &N,
) -> Outcome {
    match probe {
        Probe::Http {
            port,
            path,
            timeout,
        } => {
            let limit = Duration::from_nanos(*timeout);
            let [a, b, c, d] = ip;
            let url = format!("http://{a}.{b}.{c}.{d}:{port}{path}");
            // Alleen de status telt; de body blijft op de verbinding, en die
            // gaat met het antwoord dicht.
            let ask = async { client.open(Req::get(&url, limit)).await.map(|r| r.status) };
            Outcome::Http(within(ask, nap.nap(limit)).await.and_then(Result::ok))
        }
        Probe::Tcp { port, timeout } => {
            let limit = nap.nap(Duration::from_nanos(*timeout));
            Outcome::Tcp(within(client.reach(ip, *port), limit).await == Some(true))
        }
        // De API weigert een file-check voor een hop-job (`Job::check_runnable`).
        Probe::File { .. } => Outcome::File(None),
    }
}

/// De probe-taak: bezit `client`, voert de controles uit `jobs` uit.
pub async fn probe_task<C: Connect, R: Resolve, N: Nap>(
    mut client: Client<C, R>,
    jobs: &'static ProbeQueue,
    inbox: &'static Inbox,
    nap: N,
) {
    loop {
        let ProbeJob { task_id, ip, probe } = jobs.recv().await;
        let outcome = check(&mut client, ip, &probe, &nap).await;
        deliver(inbox, Mail::Probed { task_id, outcome }, &nap).await;
    }
}
