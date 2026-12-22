//! De uitgaande HTTP van de cluster: één verzoek over een verse verbinding, kaal of in TLS.
//!
//! De lease, de clusterstaat, de aanroepen bij de leader (register,
//! heartbeat, notify), de doorgifte van de leader naar zijn agents en die van
//! een agent naar de leader: allemaal één verzoek, één antwoord, en dan de
//! verbinding dicht. Dit module bezit per eigenaar (een taak) één [`Client`]:
//! de kale dial van de bewoner ([`Tcp`]: opzoeken en TCP) met daarboven
//! `leanhttps::WebDial` (TLS met `leantls::MOZILLA_ROOTS` als het `https`
//! is), en een eigen `applib::rand::Rng` voor de willekeur van de
//! handshakes. Een verbinding leeft één verzoek; er is geen pool van
//! verbindingen, want de aanroepen zijn zeldzaam (een lease-renew per tien
//! seconden) en een herbruikte verbinding naar een node die intussen
//! herstartte is een fout die een verse nooit heeft.
//!
//! Termijnen: de dial heeft er een (de [`Connect`] van de binary), de
//! handshake die van `WebDial` (20 s), de kop krijgt `timeout`, en de body
//! loopt op de stilte-grens van [`Idle`].
//!
//! Wat hier niet staat: welke URL en welke koppen (de backends in
//! [`crate::s3`], de link in [`crate::link`], de doorgifte in
//! [`crate::forward`]).

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::task::{Context, Poll};
use core::time::Duration;

use applib::rand::Rng;
use leanhttp::{AsyncRead, AsyncWrite, Close, IoError};
use leanhttps::{Link, WebDial};
use leantls::Entropy;

use crate::fetch::{Connect, Resolve, Tcp, Trace, Web};

/// Een verbinding waarop "geen termijn" een stiltetermijn is.
///
/// leanhttp zet de termijn na de kop op `None`: een download van een uur mag
/// duren. Maar wie `idle` lang geen byte stuurt terwijl er iemand op wacht, is
/// weg (een flip of een router liet de verbinding vallen, en dat zegt niemand).
///
/// Een termijn van applib's `TcpConn` is een vast moment vanaf het zetten, dus
/// de stilte wordt gezet als een lees gaat wachten, en vervalt bij de volgende
/// byte: een trage stroom die vordert, raakt hem nooit, en tijd waarin
/// niemand leest, telt niet. Een termijn die de aanroeper zelf zet (de kop, de
/// handshake), gaat ongewijzigd door.
pub struct Idle<C> {
    inner: C,
    idle: Duration,
    read: Silence,
    write: Silence,
}

/// Waar de stilte van één richting staat.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Silence {
    /// De aanroeper zette zelf een termijn.
    Off,
    /// Niemand wacht.
    Rest,
    /// Er wacht iemand; de termijn loopt.
    Runs,
}

impl<C> Idle<C> {
    /// `inner` met hoogstens `idle` stilte per lees of schrijf.
    pub fn new(inner: C, idle: Duration) -> Self {
        Self {
            inner,
            idle,
            read: Silence::Rest,
            write: Silence::Rest,
        }
    }
}

/// Eén poll van `io` onder de stilte `state`: `set` zet of wist de termijn.
fn listen<C>(
    inner: &mut C,
    state: &mut Silence,
    idle: Duration,
    mut io: impl FnMut(&mut C) -> Poll<Result<usize, IoError>>,
    set: impl Fn(&mut C, Option<Duration>) -> Result<(), IoError>,
) -> Poll<Result<usize, IoError>> {
    let mut got = io(inner);
    match (&got, *state) {
        (Poll::Pending, Silence::Rest) => {
            set(inner, Some(idle))?;
            *state = Silence::Runs;
            // Nog een keer: zo staat de wekker op deze taak.
            got = io(inner);
        }
        (Poll::Ready(Ok(_)), Silence::Runs) => {
            set(inner, None)?;
            *state = Silence::Rest;
        }
        _ => {}
    }
    got
}

impl<C: AsyncRead> AsyncRead for Idle<C> {
    fn poll_read(&mut self, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<Result<usize, IoError>> {
        listen(
            &mut self.inner,
            &mut self.read,
            self.idle,
            |c| c.poll_read(cx, buf),
            C::set_read_timeout,
        )
    }

    fn set_read_timeout(&mut self, t: Option<Duration>) -> Result<(), IoError> {
        self.read = t.map_or(Silence::Rest, |_| Silence::Off);
        self.inner.set_read_timeout(t)
    }
}

impl<C: AsyncWrite> AsyncWrite for Idle<C> {
    fn poll_write(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<Result<usize, IoError>> {
        listen(
            &mut self.inner,
            &mut self.write,
            self.idle,
            |c| c.poll_write(cx, buf),
            C::set_write_timeout,
        )
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), IoError>> {
        self.inner.poll_flush(cx)
    }

    fn set_write_timeout(&mut self, t: Option<Duration>) -> Result<(), IoError> {
        self.write = t.map_or(Silence::Rest, |_| Silence::Off);
        self.inner.set_write_timeout(t)
    }
}

impl<C: Close> Close for Idle<C> {
    fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), IoError>> {
        self.inner.poll_close(cx)
    }

    fn has_grown(&self) -> bool {
        self.inner.has_grown()
    }
}

/// Eén uitgaand verzoek.
#[derive(Clone, Copy, Debug)]
pub struct Req<'a> {
    /// De methode (`GET`, `PUT`, ...).
    pub method: &'a str,
    /// De absolute URL, `http://` of `https://`.
    pub url: &'a str,
    /// Extra koppen.
    pub headers: &'a [(&'a str, &'a str)],
    /// De body, als die er is.
    pub body: Option<&'a [u8]>,
    /// Hoe lang de kop van het antwoord mag uitblijven.
    pub timeout: Duration,
}

impl<'a> Req<'a> {
    /// Een `GET` op `url` zonder koppen.
    pub fn get(url: &'a str, timeout: Duration) -> Self {
        Self {
            method: "GET",
            url,
            headers: &[],
            body: None,
            timeout,
        }
    }
}

/// Een gebufferd antwoord: status, de koppen die de cluster leest, en de body.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Reply {
    /// De status.
    pub status: u16,
    /// De `ETag`, als die er was en niet leeg is.
    pub etag: Option<String>,
    /// Het `Content-Type`, als dat er was.
    pub content_type: Option<String>,
    /// De body.
    pub body: Vec<u8>,
}

/// Een open antwoord: de body staat nog op de verbinding (een stroom).
pub type Open<C> = leanhttp::Response<Link<C>>;

/// De HTTP-client van één eigenaar.
pub struct Client<C, R> {
    connect: C,
    resolver: R,
    rng: Rng,
    /// Nu in Unix-seconden, de datum van een keten: de wandklok van de kern,
    /// die de start zette vóór de eerste verbinding naar buiten.
    clock: fn() -> Option<u64>,
    /// Wat de kale dial van het laatste verzoek zag.
    trace: Trace,
}

impl<C: Connect, R: Resolve> Client<C, R> {
    /// Een client over `connect` en `resolver`, met `rng` voor de handshakes.
    pub fn new(connect: C, resolver: R, rng: Rng, clock: fn() -> Option<u64>) -> Self {
        Self {
            connect,
            resolver,
            rng,
            clock,
            trace: Trace::default(),
        }
    }

    /// De webdialer van één verzoek: [`Tcp`] eronder, TLS met de
    /// Mozilla-wortels voor `https`, verse willekeur per handshake.
    ///
    /// Na een mislukking geeft [`Client::reason`] de zin, met
    /// `WebDial::last_error` van deze dialer erbij.
    pub fn web(&mut self) -> Web<'_, C, R, impl FnMut() -> Option<Entropy> + '_> {
        let rng = &mut self.rng;
        let tcp = Tcp {
            connect: &mut self.connect,
            resolver: &mut self.resolver,
            trace: &mut self.trace,
        };
        WebDial::new(tcp, leantls::MOZILLA_ROOTS, self.clock, move || {
            Some(Entropy::new(rng.array()))
        })
    }

    /// Het S3-transport van één verzoek: `leans3http::Http` over
    /// [`Client::web`], op `clock`.
    ///
    /// Eén poging binnen `budget` (verbinden, verzoek en hele body), en de
    /// kop ook binnen `budget`: een lease-aanroep heeft één budget, en de
    /// verkiezing is zelf de herkansing (elke tien seconden). De body streamt
    /// sinds lean 3.1.12 met dezelfde termijn als voortgangsgrens; de maat van
    /// een gebufferde GET bewaakt leans3 zelf.
    pub fn s3<K: leans3http::Clock + Clone>(
        &mut self,
        clock: K,
        budget: Duration,
    ) -> leans3http::Http<impl leanhttp::Dial + '_, K> {
        let mut http = leans3http::Http::new(self.web(), clock);
        http.limits = leans3http::Limits {
            deadline: budget,
            header: budget,
            progress: budget,
        };
        http
    }

    /// Waarom de kale dial van het laatste verzoek faalde, en wist het.
    pub fn dial_why(&mut self) -> Option<String> {
        self.trace.why.take()
    }

    /// Waarom een verzoek over [`Client::web`] faalde, als zin voor de log:
    /// de TLS-reden (`tls`, uit `WebDial::last_error`), anders de stap van
    /// de kale dial, anders de fout van leanhttp.
    pub fn reason(&mut self, e: leanhttp::Error, tls: Option<leanhttps::Error>) -> String {
        let why = self.trace.why.take();
        match (tls, why) {
            (Some(leanhttps::Error::ChainWithoutName), _) => String::from(
                "https to a bare address cannot verify a certificate chain; use a host name",
            ),
            (Some(t), _) => format!("tls {}: {t}", self.trace.host),
            (None, Some(why)) => why,
            (None, None) => format!("{e}"),
        }
    }

    /// Opent een verzoek en geeft het antwoord met de body nog op de verbinding.
    ///
    /// Volgt geen redirect: een API-aanroep of een getekend S3-verzoek hoort
    /// er geen te krijgen, en een omleiding zou de koppen (de sleutel) naar
    /// een andere host sturen. Elke status is een antwoord; alleen transport
    /// en termijn zijn een fout, met de reden erin.
    pub async fn open(&mut self, req: Req<'_>) -> Result<Open<C::Conn>, String> {
        let mut header = leanhttp::Header::new();
        for (k, v) in req.headers {
            header
                .set(k, v)
                .map_err(|e| format!("{} {}: header {k}: {e}", req.method, redact(req.url)))?;
        }
        let call = leanhttp::Call {
            method: req.method,
            url: req.url,
            header,
            body: req.body,
            header_timeout: Some(req.timeout),
            no_follow: true,
            ..leanhttp::Call::default()
        };
        let mut dial = self.web();
        let got = leanhttp::fetch(&mut dial, call).await;
        let tls = dial.last_error();
        drop(dial);
        got.map_err(|e| {
            format!(
                "{} {}: {}",
                req.method,
                redact(req.url),
                self.reason(e, tls)
            )
        })
    }

    /// Of een TCP-verbinding met `ip:port` lukt; ze gaat meteen weer dicht.
    pub async fn reach(&mut self, ip: [u8; 4], port: u16) -> bool {
        self.connect.connect(ip, port).await.is_ok()
    }

    /// Eén verzoek met de body gebufferd, hoogstens `limit` bytes.
    pub async fn request(&mut self, req: Req<'_>, limit: usize) -> Result<Reply, String> {
        let mut resp = self.open(req).await?;
        let body = resp
            .read_to_end(limit)
            .await
            .map_err(|e| format!("{} {}: body: {e}", req.method, redact(req.url)))?;
        let etag = resp
            .header
            .get("ETag")
            .filter(|e| !e.is_empty())
            .map(String::from);
        let content_type = resp.header.get("Content-Type").map(String::from);
        let status = resp.status;
        // Dicht: de verbinding leeft één verzoek (zie de moduledoc).
        if let Some(mut conn) = resp.release().await {
            let _ = leanhttp::close(&mut conn).await;
        }
        Ok(Reply {
            status,
            etag,
            content_type,
            body,
        })
    }
}

/// Een URL zonder `gebruiker:wachtwoord@`, zodat een geheim in de URL niet in een logregel belandt.
pub fn redact(url: &str) -> String {
    let (scheme, rest) = match url.split_once("://") {
        Some((s, r)) => (Some(s), r),
        None => (None, url),
    };
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(end);
    let host = match authority.rsplit_once('@') {
        Some((_, host)) => host,
        None => authority,
    };
    match scheme {
        Some(s) => format!("{s}://{host}{tail}"),
        None => format!("{host}{tail}"),
    }
}
