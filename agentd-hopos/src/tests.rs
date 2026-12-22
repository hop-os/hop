//! De keten van HTTP-verzoek tot `SystemApi`-frames, met een nep-kern.
//!
//! `POST /v1/jobs` gaat als bytes door leanhttp en `hop-http` naar de
//! leader van de node; die plaatst op de eigen agent, de agent geeft een
//! start, de runner vraagt de kern om een slot en stroomt het image erin
//! (echte frames door `applib::sys::Client`, gelezen met de decoders van
//! `abi`), en de kern zegt `Placed`. Daarna zegt `GET /tasks` "running".

use alloc::collections::{BTreeMap, VecDeque};
use alloc::string::String;
use alloc::vec::Vec;
use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::cell::{Cell, RefCell};
use std::rc::Rc;

use abi::systemapi::PrivOp;
use api::{Method, Request};
use hop_http::{Ask, Chunk, Reply, Streams};
use hopos_runner::KernSys;
use hopos_runner::fake::FakeKern;
use leanhttp::{AsyncRead, AsyncWrite, Close, IoError};
use types::json::Value;

use core::sync::atomic::{AtomicU64, Ordering::Relaxed};
use core::time::Duration;
use sync::mpsc::Mailbox;
use sync::spsc::Channel;

use crate::download::{Orders, Pieces, download_task};
use crate::env::{BootConfig, BootError};
use crate::forward::Routed;
use crate::{Answer, Handoff, Hub, Images, Kept, Node, Port, Question, Sink};

const KEY: &[u8] = b"test-key";
const T0: u64 = 1_788_220_800 * types::time::SECOND;
const ELF: &[u8] = b"\x7fELF-the-web-app-image-bytes";
const JOB: &str = r#"{"name":"web","artifacts":[{"url":"http://images/web.elf"}],"cpu_shares":1024,"memory_limit":33554432}"#;

/// Een server in het geheugen: per URL de bytes; de test kan ze vervangen.
type Files = Rc<RefCell<BTreeMap<String, Vec<u8>>>>;

/// Artifacts uit het geheugen, in brokken van `.1` bytes.
struct MemImages(Files, usize);

impl MemImages {
    /// Brokken van 8 bytes: veel brokken voor een klein image.
    fn new(files: BTreeMap<String, Vec<u8>>) -> Self {
        Self(Rc::new(RefCell::new(files)), 8)
    }
}

impl Images for MemImages {
    async fn fetch<K: Sink>(&mut self, a: &types::Artifact, sink: &mut K) -> Result<(), String> {
        let url = a.url.as_str();
        let bytes = self.0.borrow().get(url).cloned();
        let bytes = bytes.ok_or_else(|| format!("404 {url}"))?;
        sink.begin(bytes.len() as u64).await?;
        for c in bytes.chunks(self.1) {
            sink.chunk(c).await?;
        }
        Ok(())
    }
}

type TestNode = Node<
    KernSys<applib::sys::Client<hopos_runner::fake::FakeDial, hopos_runner::fake::NeverTimer>>,
    MemImages,
>;

/// Het adres van `slot` op het slot-LAN, zoals applib het een app geeft: een
/// /16, slot i is 10.100.0.1 + i (hop-os b5bd0a2).
pub(crate) fn slot_ip(slot: u64) -> String {
    let [a, b, c, d] = applib::net::slot_ip(slot);
    format!("{a}.{b}.{c}.{d}")
}

fn cfg() -> BootConfig {
    cfg_with(&[])
}

/// [`cfg`] met extra sleutels van de kern erbij.
fn cfg_with(extra: &[(&'static str, &'static str)]) -> BootConfig {
    let mut env = BTreeMap::new();
    env.insert("HOPOS_APIKEY", "test-key");
    env.insert("HOPOS_NODE", "n1");
    env.insert("HOPOS_NODE_IP", "10.0.0.5");
    env.insert("HOPOS_CORES", "4");
    env.insert("HOPOS_MEMORY", "1073741824");
    env.extend(extra.iter().copied());
    BootConfig::from_env(|k| env.get(k).map(|v| String::from(*v)), 2, &slot_ip(2)).unwrap()
}

fn node() -> (TestNode, FakeKern) {
    let k = FakeKern::new();
    let sys = KernSys::new(k.client());
    let mut images = BTreeMap::new();
    images.insert(String::from("http://images/web.elf"), ELF.to_vec());
    (Node::new(&cfg(), sys, MemImages::new(images), T0), k)
}

struct Mem {
    input: Vec<u8>,
    at: usize,
    out: Rc<RefCell<Vec<u8>>>,
}

impl AsyncRead for Mem {
    fn poll_read(&mut self, _: &mut Context<'_>, buf: &mut [u8]) -> Poll<Result<usize, IoError>> {
        let rest = &self.input[self.at..];
        let n = rest.len().min(buf.len());
        buf[..n].copy_from_slice(&rest[..n]);
        self.at += n;
        Poll::Ready(Ok(n))
    }
}

impl AsyncWrite for Mem {
    fn poll_write(&mut self, _: &mut Context<'_>, buf: &[u8]) -> Poll<Result<usize, IoError>> {
        self.out.borrow_mut().extend_from_slice(buf);
        Poll::Ready(Ok(buf.len()))
    }
}

impl Close for Mem {
    fn poll_close(&mut self, _: &mut Context<'_>) -> Poll<Result<(), IoError>> {
        Poll::Ready(Ok(()))
    }
}

fn block_on<F: Future>(f: F) -> F::Output {
    let mut f = pin!(f);
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..100_000 {
        if let Poll::Ready(v) = f.as_mut().poll(&mut cx) {
            return v;
        }
    }
    panic!("future bleef hangen");
}

/// Een ondertekend verzoek als bytes op de draad.
fn wire(method: &str, path: &str, body: &str) -> Vec<u8> {
    let sig = auth::sign(KEY, method, path, body.as_bytes());
    let sig = core::str::from_utf8(&sig).unwrap();
    format!(
        "{method} {path} HTTP/1.1\r\nHost: n1\r\nX-Hop-Auth: {sig}\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

/// Geen stromen in deze tests: wie er toch een opent, krijgt meteen het einde.
struct NoStreams;

impl Streams for NoStreams {
    async fn poll(&mut self, _ask: Ask) -> Chunk {
        Chunk {
            done: true,
            ..Chunk::default()
        }
    }
    async fn nap(&mut self, _d: core::time::Duration) {}
    fn now(&self) -> u64 {
        0
    }
    fn done(&mut self) {}
}

/// Stuurt `raw` door leanhttp en hop-http naar `port` van de node, en haalt
/// daarna de downloads op die het verzoek gaf (zonder downloadtaak, zie
/// `Node::settle`); het antwoord als (status, body).
fn http(node: &mut TestNode, port: Port, raw: Vec<u8>) -> (u16, String) {
    let out = Rc::new(RefCell::new(Vec::new()));
    let conn = Mem {
        input: raw,
        at: 0,
        out: out.clone(),
    };
    block_on(hop_http::serve(
        hop_http::Turn::New(conn),
        async |req: Request| reply(node.handle_routed(port, &req, T0).await.unwrap()),
        &mut NoStreams,
    ))
    .unwrap();
    block_on(node.settle(T0));
    reply_of(&out)
}

/// Het antwoord op de draad als (status, body).
fn reply_of(out: &Rc<RefCell<Vec<u8>>>) -> (u16, String) {
    let text = String::from_utf8(out.borrow().clone()).unwrap();
    let status = text[9..12].parse().unwrap();
    let body = text
        .split_once("\r\n\r\n")
        .map(|(_, b)| String::from(b))
        .unwrap_or_default();
    (status, body)
}

/// Een tik, en dan de downloads die hij gaf (een herstart).
/// Een antwoord van de node; een doorgifte kan in deze toetsen niet (een
/// luide 502, zoals de werker hem zou weigeren).
fn reply(r: Routed) -> Reply {
    match r {
        Routed::Reply(r) => r,
        Routed::Forward(f) => Reply::Plain(crate::node::refuse_forward(&f)),
    }
}

/// Eén verzoek op `port`, met de acties van de agent erna.
fn handle(n: &mut TestNode, port: Port, req: &Request, now: u64) -> Reply {
    reply(block_on(n.handle_routed(port, req, now)).unwrap())
}

fn tick(node: &mut TestNode, now: u64) {
    block_on(node.tick(now)).unwrap();
    block_on(node.settle(now));
}

#[test]
fn post_a_job_and_the_kernel_places_it() {
    let (mut n, k) = node();
    assert!(n.take_lines().iter().any(|l| l.contains("HOP_LEADER")));

    let (status, body) = http(&mut n, Port::Leader, wire("POST", "/v1/jobs", JOB));
    assert!((200..300).contains(&status), "{status} {body}");

    // De kern kreeg START_SLOT en de brokken van het image, en plaatste het.
    {
        let st = k.0.borrow();
        assert_eq!(st.ops[0], PrivOp::StartSlot.op());
        let streams = st
            .ops
            .iter()
            .filter(|&&o| o == PrivOp::StreamImage.op())
            .count();
        assert_eq!(streams, ELF.len().div_ceil(8), "{:?}", st.ops);
        let slot = &st.slots[&1];
        assert!(slot.placed);
        assert_eq!(slot.image, ELF);
        assert_eq!(slot.job, "web");
        assert_eq!(slot.memory_limit, 32 << 20);
    }
    let lines = n.take_lines();
    assert!(
        lines.iter().any(|l| l.contains("HOP_JOB_PLACED slot=1")),
        "{lines:?}"
    );

    // De agent-API zegt "running".
    let (status, body) = http(&mut n, Port::Agent, wire("GET", "/tasks", ""));
    assert_eq!(status, 200, "{body}");
    let tasks = types::json::parse(body.as_bytes()).unwrap();
    let t = &tasks.as_array().unwrap()[0];
    let field = |k: &str| {
        t.as_object()
            .unwrap()
            .get(k)
            .cloned()
            .unwrap_or(Value::Null)
    };
    assert_eq!(field("job_name").as_str(), Some("web"));
    assert_eq!(field("state").as_str(), Some("running"));
    assert_eq!(field("pid").as_i64(), Some(1));

    // Via de agent-poort gaat /v1/status in-proces naar de eigen leader.
    let (status, body) = http(&mut n, Port::Agent, wire("GET", "/v1/status", ""));
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"web\":1"), "{body}");

    // Een tik pollt de kooi bij de kern (SLOT_STATUS) en laat hem draaien.
    tick(&mut n, T0 + 6 * types::time::SECOND);
    assert!(k.0.borrow().ops.contains(&PrivOp::SlotStatus.op()));
    assert_eq!(
        n.agent().tasks().next().unwrap().state,
        types::TaskState::Running
    );
}

/// Een node met web geplaatst en een kernbundel op de server; de nep-kern
/// neemt de FLIP aan als `flip_ok`.
fn placed_for_a_flip(flip_ok: bool) -> (TestNode, FakeKern) {
    let k = FakeKern::new();
    k.0.borrow_mut().flip_ok = flip_ok;
    let sys = KernSys::new(k.client());
    let mut images = BTreeMap::new();
    images.insert(String::from("http://images/web.elf"), ELF.to_vec());
    images.insert(
        String::from("http://images/k.flip"),
        b"\x7fELF-a-kernel-bundle".to_vec(),
    );
    let mut n = Node::new(&cfg(), sys, MemImages::new(images), T0);
    http(&mut n, Port::Leader, wire("POST", "/v1/jobs", JOB));
    assert!(k.0.borrow().slots[&1].placed);
    n.take_lines();
    (n, k)
}

/// Alleen warm (Derek, 01-11): de taken draaien door, ja of nee. Een
/// weigering van de kern is een 502 aan de aanroeper, het bundelslot is
/// opgeruimd en er stopt niets. (De body zelf toetst `api`.)
#[test]
fn a_flip_is_warm_and_a_refusal_is_a_no() {
    let flip = |n: &mut TestNode| {
        let sum = "ab".repeat(32);
        let body = format!(r#"{{"url":"http://images/k.flip","sha256":"{sum}"}}"#);
        http(n, Port::Agent, wire("POST", "/flip", &body))
    };
    for ok in [true, false] {
        let (mut n, k) = placed_for_a_flip(ok);
        let (status, body) = flip(&mut n);
        let lines = n.take_lines();
        if ok {
            assert_eq!(status, 202, "{body}");
            assert!(
                lines.iter().any(|l| l.contains("HOP_FLIP_ACCEPTED")),
                "{lines:?}"
            );
        } else {
            assert_eq!(status, 502, "{body}");
            assert!(body.contains("kernel refused the flip"), "{body}");
            assert!(
                lines.iter().any(|l| l.contains("HOP_FLIP_FAIL")),
                "{lines:?}"
            );
            let jobs: Vec<String> = k.0.borrow().slots.values().map(|s| s.job.clone()).collect();
            assert_eq!(jobs, ["web"], "the bundle slot is gone");
        }
        assert!(k.0.borrow().ops.contains(&PrivOp::Flip.op()));
        let web =
            k.0.borrow()
                .slots
                .values()
                .any(|s| s.job == "web" && s.placed);
        assert!(web, "the task runs on");
        assert_eq!(
            n.agent().tasks().next().unwrap().state,
            types::TaskState::Running
        );
        placed_matches_the_agent(&mut n);
    }
}

/// Wat de leader geplaatst telt en wat de agent heeft, moet hetzelfde zijn.
fn placed_matches_the_agent(n: &mut TestNode) {
    let (_, body) = http(n, Port::Agent, wire("GET", "/v1/status", ""));
    assert!(body.contains("\"web\":1"), "{body}");
    assert_eq!(n.agent().placed_task_counts().get("web"), Some(&1));
}

/// Een vervangen artifact onder dezelfde URL: de volgende plaatsing krijgt het nieuwe image.
///
/// Hop houdt geen image vast; elke plaatsing haalt de URL opnieuw (GEMETEN
/// 03-10 op de LicheeRV: een vervangen welcome-riscv64.elf in de rollende
/// release kwam minutenlang oud binnen, maar dat was de redirect van
/// GitHub, niet Hop). Deze toets houdt dat zo: DELETE en POST van dezelfde
/// job plaatsen wat de server nu heeft.
#[test]
fn a_replaced_artifact_is_what_the_next_placement_gets() {
    const NEW: &[u8] = b"\x7fELF-the-new-web-app";
    let k = FakeKern::new();
    let sys = KernSys::new(k.client());
    let mut files = BTreeMap::new();
    files.insert(String::from("http://images/web.elf"), ELF.to_vec());
    let images = MemImages::new(files);
    let server = images.0.clone();
    let mut n = Node::new(&cfg(), sys, images, T0);
    http(&mut n, Port::Leader, wire("POST", "/v1/jobs", JOB));
    assert_eq!(k.0.borrow().slots[&1].image, ELF);

    server
        .borrow_mut()
        .insert(String::from("http://images/web.elf"), NEW.to_vec());
    let (status, body) = http(&mut n, Port::Leader, wire("DELETE", "/v1/jobs/web", ""));
    assert_eq!(status, 204, "{body}");
    tick(&mut n, T0 + types::time::SECOND);
    assert!(k.0.borrow().slots.is_empty(), "de oude bewoner is weg");
    let (status, body) = http(&mut n, Port::Leader, wire("POST", "/v1/jobs", JOB));
    assert!((200..300).contains(&status), "{status} {body}");
    let st = k.0.borrow();
    let placed: Vec<_> = st.slots.values().filter(|s| s.placed).collect();
    assert_eq!(placed.len(), 1, "{:?}", st.slots.keys());
    assert_eq!(placed[0].image, NEW);
}

#[test]
fn an_unsigned_job_never_reaches_the_kernel() {
    let (mut n, k) = node();
    let raw = format!(
        "POST /v1/jobs HTTP/1.1\r\nHost: n1\r\nContent-Length: {}\r\n\r\n{JOB}",
        JOB.len()
    );
    let (status, _) = http(&mut n, Port::Leader, raw.into_bytes());
    assert_eq!(status, 401);
    assert!(k.0.borrow().ops.is_empty());
}

#[test]
fn a_full_kernel_gives_the_task_back() {
    // Een plaatsing die niet past: de kern zegt het op geheugen (er is geen
    // maximum aantal slots), en Hop geeft de taak terug.
    let k = FakeKern::new();
    k.0.borrow_mut().memory = 16 << 20;
    let sys = KernSys::new(k.client());
    let mut images = BTreeMap::new();
    images.insert(String::from("http://images/web.elf"), ELF.to_vec());
    let mut n = Node::new(&cfg(), sys, MemImages::new(images), T0);
    let (status, body) = http(&mut n, Port::Leader, wire("POST", "/v1/jobs", JOB));
    assert!(status < 500, "{status} {body}");
    let lines = n.take_lines();
    assert!(
        lines
            .iter()
            .any(|l| l.contains("HOP_JOB_FAILED") && l.contains("does not fit")),
        "{lines:?}"
    );
    assert!(k.0.borrow().slots.is_empty());
}

#[test]
fn a_missing_artifact_frees_the_reservation() {
    let k = FakeKern::new();
    let sys = KernSys::new(k.client());
    let mut n = Node::new(&cfg(), sys, MemImages::new(BTreeMap::new()), T0);
    http(&mut n, Port::Leader, wire("POST", "/v1/jobs", JOB));
    let lines = n.take_lines();
    assert!(
        lines
            .iter()
            .any(|l| l.contains("404 http://images/web.elf")),
        "{lines:?}"
    );
    assert!(k.0.borrow().slots.is_empty());
}

#[test]
fn boot_config_fails_closed_without_a_key() {
    let none = |_: &str| None::<String>;
    assert_eq!(
        BootConfig::from_env(none, 3, &slot_ip(3)),
        Err(BootError::NoKey)
    );
    let insecure = |k: &str| {
        let v = match k {
            "HOPOS_INSECURE" => "1",
            "HOPOS_CORES" => "2",
            "HOPOS_MEMORY" => "1073741824",
            _ => return None,
        };
        Some(String::from(v))
    };
    // Een slot boven 254: het slot-LAN is een /16, geen maximum aantal slots.
    let c = BootConfig::from_env(insecure, 300, &slot_ip(300)).unwrap();
    assert!(c.insecure && c.api_key.is_empty());
    assert_eq!(c.node_id, "hopos-300");
    assert_eq!((c.port, c.leader_port()), (8080, 9080));
    assert_eq!(c.node_ip, "10.100.1.45");
    // Wat de kern altijd geeft, heeft geen standaard: zonder is de config fout.
    for var in ["HOPOS_CORES", "HOPOS_MEMORY"] {
        let without = |k: &str| (k != var).then(|| insecure(k)).flatten();
        assert_eq!(
            BootConfig::from_env(without, 3, "x"),
            Err(BootError::Missing(var))
        );
    }
    let bad = |k: &str| match k {
        "HOPOS_CORES" => Some(String::from("many")),
        _ => insecure(k),
    };
    assert!(matches!(
        BootConfig::from_env(bad, 3, "x"),
        Err(BootError::Bad {
            var: "HOPOS_CORES",
            ..
        })
    ));
    assert_eq!(cfg().api_key, KEY);
}

#[test]
fn the_system_core_comes_from_the_env() {
    let base = [("HOPOS_INSECURE", "1"), ("HOPOS_MEMORY", "1073741824")];
    let conf = |pairs: &[(&str, &'static str)]| {
        let get = |k: &str| {
            pairs
                .iter()
                .chain(base.iter())
                .find(|(n, _)| *n == k)
                .map(|(_, v)| String::from(*v))
        };
        BootConfig::from_env(get, 2, "x")
    };
    let with = |pairs: &[(&str, &'static str)]| {
        let c = conf(pairs).unwrap();
        (c.cores, c.system_core)
    };
    // De kern zegt het: 0 eigen cores is dan de waarheid.
    assert_eq!(
        with(&[("HOPOS_CORES", "0"), ("HOPOS_SYSTEM_CORE", "1")]),
        (0, true)
    );
    assert_eq!(
        with(&[("HOPOS_CORES", "2"), ("HOPOS_SYSTEM_CORE", "1")]),
        (2, true)
    );
    // Ook zonder system-core telt wat de kern zegt.
    assert_eq!(with(&[("HOPOS_CORES", "0")]), (0, false));
    assert_eq!(
        with(&[("HOPOS_CORES", "3"), ("HOPOS_SYSTEM_CORE", "0")]),
        (3, false)
    );
}

#[test]
fn the_hub_carries_a_request_and_its_answer() {
    let hub = Hub::new(2);
    let req = Request::new(Method::Get, "/health", b"");
    let mut ask = pin!(hub.ask(1, Port::Agent, req.clone()));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(ask.as_mut().poll(&mut cx).is_pending());
    assert!(block_on_ready(hub.wait()));
    let (slot, got) = hub.next().unwrap();
    assert_eq!((slot, got), (1, Question::Http(Port::Agent, req)));
    hub.answer(1, Answer::Reply(Reply::Plain(api::Response::empty(204))));
    match ask.as_mut().poll(&mut cx) {
        Poll::Ready(Reply::Plain(r)) => assert_eq!(r.status, 204),
        other => panic!("{other:?}"),
    }
    assert!(hub.next().is_none());
}

/// Eén poll: is `f` meteen klaar?
fn block_on_ready<F: Future>(f: F) -> bool {
    let mut f = pin!(f);
    f.as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_ready()
}

#[test]
fn a_fresh_resident_stops_what_the_kernel_still_runs() {
    let (mut n, k) = node();
    // Hop zit in zijn eigen slot (2 in deze toetsen: `cfg`, uit `App::slot`,
    // niet aangenomen als 1); de kern somt het op, de veger blijft eraf. De
    // app krijgt het laagste vrije slot, 1.
    k.0.borrow_mut().slots.insert(
        2,
        hopos_runner::fake::FakeSlot {
            placed: true,
            ..Default::default()
        },
    );
    http(&mut n, Port::Leader, wire("POST", "/v1/jobs", JOB));
    tick(&mut n, T0 + types::time::SECOND);
    assert_eq!(k.0.borrow().slots.len(), 2);
    // Een nieuwe Hop over dezelfde kern zonder staat (een koude boot): de
    // bewoner in slot 1 is van niemand en gaat weg.
    k.0.borrow_mut().state.clear();
    let sys = KernSys::new(k.client());
    let mut again = Node::new(&cfg(), sys, MemImages::new(BTreeMap::new()), T0);
    assert_eq!(restore(&mut again, &k, T0), Ok(Kept::Clean));
    block_on(again.sweep_strays()).unwrap();
    assert_eq!(k.0.borrow().slots.keys().copied().collect::<Vec<_>>(), [2]);
    assert!(
        again
            .take_lines()
            .iter()
            .any(|l| l.contains("HOP_STRAY_STOPPED slot=1"))
    );
    assert_eq!(again.agent().tasks().count(), 0);
}

#[test]
fn the_sweep_has_no_slot_limit() {
    // Er is geen maximum aantal slots (hop-os b5bd0a2, een slot-LAN van /16):
    // de veger vraagt de bezette slots in stukken (SLOTS, zoals getdents),
    // ook voorbij 254, en stopt elke bewoner van niemand behalve Hop zelf.
    let k = FakeKern::new();
    for slot in 1..=301 {
        let placed = hopos_runner::fake::FakeSlot {
            placed: true,
            ..Default::default()
        };
        k.0.borrow_mut().slots.insert(slot, placed);
    }
    let sys = KernSys::new(k.client());
    let mut n = Node::new(&cfg(), sys, MemImages::new(BTreeMap::new()), T0);
    assert_eq!(restore(&mut n, &k, T0), Ok(Kept::Clean));
    block_on(n.sweep_strays()).unwrap();
    assert_eq!(k.0.borrow().slots.keys().copied().collect::<Vec<_>>(), [2]);
    let stopped = n
        .take_lines()
        .iter()
        .filter(|l| l.contains("HOP_STRAY_STOPPED"))
        .count();
    assert_eq!(stopped, 300);
    let slots_calls =
        k.0.borrow()
            .ops
            .iter()
            .filter(|&&o| o == PrivOp::Slots.op())
            .count();
    assert_eq!(
        slots_calls, 3,
        "two pieces of at most 256 and the empty end"
    );
}

/// Artifacts die vóór elke brok de core teruggeven, zoals TCP waar de
/// volgende bytes nog onderweg zijn.
struct SlowImages(MemImages);

impl Images for SlowImages {
    async fn fetch<K: Sink>(&mut self, a: &types::Artifact, sink: &mut K) -> Result<(), String> {
        let url = a.url.as_str();
        let bytes = self.0.0.borrow().get(url).cloned();
        let bytes = bytes.ok_or_else(|| format!("404 {url}"))?;
        sink.begin(bytes.len() as u64).await?;
        for c in bytes.chunks(self.0.1) {
            sync::yield_now().await;
            sink.chunk(c).await?;
        }
        Ok(())
    }
}

/// Stuurt `raw` naar de node en eist het antwoord in één poll: geen wacht
/// op de kern, op het net of op een download. Haalt geen downloads op.
fn http_once(node: &mut TestNode, port: Port, raw: Vec<u8>) -> (u16, String) {
    let out = Rc::new(RefCell::new(Vec::new()));
    let conn = Mem {
        input: raw,
        at: 0,
        out: out.clone(),
    };
    let mut none = NoStreams;
    let served = pin!(hop_http::serve(
        hop_http::Turn::New(conn),
        async |req: Request| reply(node.handle_routed(port, &req, T0).await.unwrap()),
        &mut none,
    ))
    .poll(&mut Context::from_waker(Waker::noop()));
    let Poll::Ready(r) = served else {
        panic!("the API did not answer within one poll");
    };
    r.unwrap();
    reply_of(&out)
}

/// 03-10: de API mag nooit stilstaan tijdens een download.
///
/// Een image van 4 MiB in 64 brokken van 64 KiB, over een server die vóór
/// elke brok de core teruggeeft, en een kern die bij elke call eerst de
/// core teruggeeft. De downloadtaak en de eigenaar gaan om de beurt, zoals
/// op de app-core: per ronde hoogstens één brok de kern in. Halverwege
/// antwoordt `GET /v1/status` in één poll (ruim binnen 100 ms), en een
/// tweede `POST /v1/jobs` wordt aangenomen; zijn download komt na de eerste.
#[test]
fn the_api_answers_while_an_image_streams() {
    const SIZE: usize = 4 << 20;
    const CHUNK: usize = 64 << 10;
    const API: &str =
        r#"{"name":"api","artifacts":[{"url":"http://images/api.elf"}],"memory_limit":33554432}"#;
    let mut image = alloc::vec![0u8; SIZE];
    image[..4].copy_from_slice(b"\x7fELF");
    let k = FakeKern::new();
    k.0.borrow_mut().yield_reads = true;
    let sys = KernSys::new(k.client());
    let mut files = BTreeMap::new();
    files.insert(String::from("http://images/web.elf"), image);
    files.insert(String::from("http://images/api.elf"), ELF.to_vec());
    let files = Rc::new(RefCell::new(files));
    let mut n = Node::new(&cfg(), sys, MemImages(files.clone(), CHUNK), T0);

    // Aangenomen in één poll; de download is een opdracht, nog geen brok.
    let (status, body) = http_once(&mut n, Port::Leader, wire("POST", "/v1/jobs", JOB));
    assert!((200..300).contains(&status), "{status} {body}");
    assert!(!k.0.borrow().ops.contains(&PrivOp::StreamImage.op()));

    let orders: Orders = Mailbox::new();
    let pieces: Pieces = Channel::new();
    let wanted = AtomicU64::new(0);
    let (tx, mut rx) = pieces.split().unwrap();
    let images = SlowImages(MemImages(files, CHUNK));
    let mut task = pin!(download_task(images, &orders, tx, &wanted));
    let mut cx = Context::from_waker(Waker::noop());
    let mut fed = 0;
    let mut asked = None;
    for _ in 0..100_000 {
        // De flush van de eigenaar: een opdracht, en wat hij nog wil.
        if let Some(o) = n.take_order() {
            orders.try_send(o).unwrap();
        }
        wanted.store(n.wanted(), Relaxed);
        let _ = task.as_mut().poll(&mut cx);
        // Eén brok per ronde, zoals de lus van de eigenaar.
        if let Some((seq, p)) = rx.try_recv() {
            block_on(n.on_piece(seq, p, T0)).unwrap();
            fed += 1;
        }
        if fed == SIZE / CHUNK / 2 && asked.is_none() {
            let streaming =
                k.0.borrow()
                    .slots
                    .get(&1)
                    .is_some_and(|s| !s.placed && !s.image.is_empty());
            assert!(streaming, "slot 1 streams halfway");
            let t = std::time::Instant::now();
            let (status, body) = http_once(&mut n, Port::Leader, wire("GET", "/v1/status", ""));
            asked = Some(t.elapsed());
            assert_eq!(status, 200, "{body}");
            let (status, body) = http_once(&mut n, Port::Leader, wire("POST", "/v1/jobs", API));
            assert_eq!(status, 201, "{body}");
            assert!(body.contains("dispatched"), "{body}");
        }
        let placed = k.0.borrow().slots.values().filter(|s| s.placed).count();
        if placed == 2 && n.wanted() == 0 {
            break;
        }
    }
    let elapsed = asked.expect("the API was never asked during the download");
    assert!(elapsed < Duration::from_millis(100), "{elapsed:?}");
    let st = k.0.borrow();
    assert_eq!(st.slots[&1].job, "web");
    assert_eq!(st.slots[&1].image.len(), SIZE);
    assert_eq!(st.slots[&2].job, "api");
    assert_eq!(st.slots[&2].image, ELF);
    assert!(st.slots.values().all(|s| s.placed));
    drop(st);
    let lines = n.take_lines();
    for slot in ["slot=1", "slot=2"] {
        assert!(
            lines
                .iter()
                .any(|l| l.contains("HOP_JOB_PLACED") && l.contains(slot)),
            "{slot}: {lines:?}"
        );
    }
}

/// Een download die de node opgeeft (de taak stopt halverwege), stopt bij
/// zijn volgende brok; de kooi is weg en de volgende download loopt gewoon.
#[test]
fn a_stopped_task_cancels_its_download() {
    const SIZE: usize = 1 << 20;
    const CHUNK: usize = 64 << 10;
    let mut image = alloc::vec![0u8; SIZE];
    image[..4].copy_from_slice(b"\x7fELF");
    let k = FakeKern::new();
    let sys = KernSys::new(k.client());
    let mut files = BTreeMap::new();
    files.insert(String::from("http://images/web.elf"), image);
    let files = Rc::new(RefCell::new(files));
    let mut n = Node::new(&cfg(), sys, MemImages(files.clone(), CHUNK), T0);
    http_once(&mut n, Port::Leader, wire("POST", "/v1/jobs", JOB));

    let orders: Orders = Mailbox::new();
    let pieces: Pieces = Channel::new();
    let wanted = AtomicU64::new(0);
    let (tx, mut rx) = pieces.split().unwrap();
    let images = SlowImages(MemImages(files, CHUNK));
    let mut task = pin!(download_task(images, &orders, tx, &wanted));
    let mut cx = Context::from_waker(Waker::noop());
    let mut fed = 0;
    for _ in 0..10_000 {
        if let Some(o) = n.take_order() {
            orders.try_send(o).unwrap();
        }
        wanted.store(n.wanted(), Relaxed);
        let _ = task.as_mut().poll(&mut cx);
        if let Some((seq, p)) = rx.try_recv() {
            block_on(n.on_piece(seq, p, T0)).unwrap();
            fed += 1;
        }
        if fed == 4 {
            break;
        }
    }
    assert_eq!(n.wanted(), 1);
    // De job weg terwijl hij stroomt: de kooi gaat terug.
    let (status, _) = http_once(&mut n, Port::Leader, wire("DELETE", "/v1/jobs/web", ""));
    assert_eq!(status, 204);
    tick(&mut n, T0 + types::time::SECOND);
    for _ in 0..10_000 {
        wanted.store(n.wanted(), Relaxed);
        let _ = task.as_mut().poll(&mut cx);
        if let Some((seq, p)) = rx.try_recv() {
            block_on(n.on_piece(seq, p, T0)).unwrap();
        }
    }
    assert_eq!(n.wanted(), 0, "nothing is downloading");
    assert!(
        k.0.borrow().slots.is_empty(),
        "{:?}",
        k.0.borrow().slots.keys()
    );
    // De downloadtaak gaf het op: geen brokken meer onderweg.
    assert!(rx.try_recv().is_none());
    let lines = n.take_lines();
    assert!(
        lines.iter().any(|l| l.contains("HOP_JOB_FAILED")),
        "{lines:?}"
    );
}

#[test]
fn a_clean_boot_seeds_the_init_jobs_once() {
    let (mut n, k) = node();
    // De headless-vorm: één artifact en geen driver is de hop-driver.
    let specs =
        r#"[{"name":"web","artifacts":[{"url":"http://images/web.elf"}],"memory_limit":33554432}]"#;
    let jobs = crate::init_jobs(specs).unwrap();
    assert_eq!(block_on(n.seed_init_jobs(jobs.clone(), T0)), Ok(1));
    block_on(n.settle(T0));
    let lines = n.take_lines();
    assert!(
        lines
            .iter()
            .any(|l| l.contains("seeded 1 init job(s): web HOP_INIT_SEEDED")),
        "{lines:?}"
    );
    assert!(
        lines.iter().any(|l| l.contains("HOP_JOB_PLACED slot=1")),
        "{lines:?}"
    );
    assert!(k.0.borrow().slots[&1].placed);
    // Een leader met jobs is geen schone boot: niets nog eens.
    assert_eq!(block_on(n.seed_init_jobs(jobs, T0)), Ok(0));
    assert_eq!(k.0.borrow().slots.len(), 1);
}

#[test]
fn broken_init_jobs_are_refused_whole() {
    // De binary stopt Hop dan bij de start (`HOP_FATAL step=init`).
    for bad in [
        "not json",
        r#"{"name":"web"}"#,
        r#"[{"name":"web","bogus_field":1,"artifacts":[{"url":"http://images/web.elf"}]}]"#,
        r#"[{"artifacts":[{"url":"http://images/web.elf"}]}]"#,
    ] {
        let r = crate::init_jobs(bad);
        assert!(r.is_err(), "{bad}: {r:?}");
    }
}

#[test]
fn the_key_wins_over_insecure_and_secrets_stay_out_of_debug() {
    let mut env = BTreeMap::new();
    env.insert("HOPOS_APIKEY", "s3cr3t-api-key");
    env.insert("HOPOS_INSECURE", "1");
    env.insert("HOPOS_S3_ENDPOINT", "https://s3.example.com");
    env.insert("HOPOS_S3_BUCKET", "hop-prod");
    env.insert("HOPOS_S3_KEY", "AKIA1");
    env.insert("HOPOS_S3_SECRET", "very-secret-value");
    env.insert("HOPOS_S3_PATHSTYLE", "1");
    env.insert("HOPOS_INIT_JOBS", r#"[{"name":"a"}]"#);
    env.insert("HOPOS_CORES", "1");
    env.insert("HOPOS_MEMORY", "268435456");
    let c = BootConfig::from_env(|k| env.get(k).map(|v| String::from(*v)), 1, &slot_ip(1)).unwrap();
    assert!(!c.insecure && c.insecure_ignored);
    assert_eq!(c.api_key, b"s3cr3t-api-key");
    let s3 = c.s3.clone().unwrap();
    assert_eq!(
        (
            s3.endpoint.as_str(),
            s3.bucket.as_str(),
            s3.key.as_str(),
            s3.path_style
        ),
        ("https://s3.example.com", "hop-prod", "AKIA1", true)
    );
    assert_eq!(c.init_jobs.as_deref(), Some(r#"[{"name":"a"}]"#));
    let shown = format!("{c:?}");
    assert!(
        !shown.contains("s3cr3t") && !shown.contains("very-secret"),
        "{shown}"
    );
    assert!(
        shown.contains("<14 bytes>") && shown.contains("<17 bytes>"),
        "{shown}"
    );
    // Zonder bucket geen S3; zonder jobs geen init-jobs.
    env.remove("HOPOS_S3_BUCKET");
    env.insert("HOPOS_INIT_JOBS", " ");
    let c = BootConfig::from_env(|k| env.get(k).map(|v| String::from(*v)), 1, "x").unwrap();
    assert!(c.s3.is_none() && c.init_jobs.is_none());
}

#[test]
fn the_hub_carries_a_poll_and_a_stream_done() {
    let hub = Hub::new(2);
    let ask = Ask::Events { seq: 3 };
    let mut poll = pin!(hub.poll(0, ask.clone()));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(poll.as_mut().poll(&mut cx).is_pending());
    assert_eq!(hub.next(), Some((0, Question::Poll(ask))));
    let c = Chunk {
        text: "event: status\ndata: {}\n\n".into(),
        seq: 4,
        done: false,
    };
    hub.answer(0, Answer::Chunk(c.clone()));
    assert_eq!(poll.as_mut().poll(&mut cx), Poll::Ready(c));
    // Afmelden wacht nergens op.
    hub.stream_done(1);
    assert_eq!(hub.next(), Some((1, Question::StreamDone)));
}

#[test]
fn the_handoff_gives_each_connection_to_a_free_worker() {
    let pool: Handoff<u32> = Handoff::new(2);
    let mut cx = Context::from_waker(Waker::noop());
    let mut w0 = pin!(pool.take(0));
    assert!(w0.as_mut().poll(&mut cx).is_pending());
    assert_eq!(pool.give(10), Ok(0));
    assert_eq!(pool.give(11), Ok(1));
    // Beide bezig: de derde komt terug bij de acceptor.
    assert_eq!(pool.give(12), Err(12));
    assert_eq!(w0.as_mut().poll(&mut cx), Poll::Ready(10));
    assert_eq!(block_on(pool.take(1)), 11);
    pool.free(1);
    assert_eq!(pool.give(12), Ok(1));
}

/// Een ondertekend verzoek zonder de draad (de query telt niet mee in de HMAC).
fn signed(method: Method, target: &str) -> Request {
    let path = target.split('?').next().unwrap();
    let sig = auth::sign(KEY, method.as_str(), path, b"");
    let mut r = Request::new(method, target, b"");
    r.headers.push((
        auth::AUTH_HEADER.into(),
        String::from_utf8(sig.to_vec()).unwrap(),
    ));
    r
}

/// Een regel van de app in slot 1 op de console van de nep-kern, zoals de
/// kern hem zet: `slot 1: ...`.
fn app_says(k: &FakeKern, line: &str) {
    k.0.borrow_mut()
        .console
        .push_back(format!("slot 1: {line}").into_bytes());
}

/// De eigenaar na `LOG_NEWS`: de console leeg in de ringen.
fn pump(node: &mut TestNode, now: u64) {
    block_on(node.pump_logs(now)).unwrap();
}

#[test]
fn a_log_is_followed_live_through_the_leader() {
    let (mut n, k) = node();
    http(&mut n, Port::Leader, wire("POST", "/v1/jobs", JOB));
    let task = n.agent().tasks().next().unwrap().id.clone();
    app_says(&k, "one");
    tick(&mut n, T0 + types::time::SECOND);
    pump(&mut n, T0 + types::time::SECOND);

    // hop logs --follow: via de leader naar de eigen agent, in-proces.
    let req = signed(
        Method::Get,
        &format!("/v1/agents/n1/logs/{task}/stdout?follow=1"),
    );
    let Reply::Stream { ask, first, .. } = handle(&mut n, Port::Leader, &req, T0) else {
        panic!("no stream");
    };
    assert!(first.is_empty());
    let c = n.poll(&ask, T0);
    assert_eq!(
        (c.text.as_str(), c.seq, c.done),
        ("data: one\n\n", 1, false)
    );
    // Niets nieuws: niets, hetzelfde nummer.
    let again = Ask::Logs {
        task_id: task.clone(),
        stream: api::LogStream::Stdout,
        seq: c.seq,
    };
    assert_eq!(n.poll(&again, T0).text, "");
    // Een nieuwe regel van de app komt er als enige bij.
    app_says(&k, "two");
    pump(&mut n, T0 + 2 * types::time::SECOND);
    let c2 = n.poll(&again, T0);
    assert_eq!((c2.text.as_str(), c2.seq), ("data: two\n\n", 2));
    // Met follow=0: de momentopname (`hop logs` zonder --follow).
    let snap = signed(
        Method::Get,
        &format!("/v1/agents/n1/logs/{task}/stdout?follow=0"),
    );
    let Reply::Events { lines, .. } = handle(&mut n, Port::Leader, &snap, T0) else {
        panic!("no snapshot");
    };
    assert_eq!(lines, ["one", "two"]);
    n.stream_done();
    // Zonder query: de levende tail, Go's contract (het dashboard vraagt zo).
    let dash = signed(Method::Get, &format!("/v1/agents/n1/logs/{task}/stdout"));
    let Reply::Stream { ask, .. } = handle(&mut n, Port::Leader, &dash, T0) else {
        panic!("the dashboard's log route is no live tail");
    };
    assert_eq!(n.poll(&ask, T0).text, "data: one\n\ndata: two\n\n");
    // Een onbekende agent: 404; een onbekende taak: geen stroom.
    let Reply::Plain(r) = handle(
        &mut n,
        Port::Leader,
        &signed(Method::Get, "/v1/agents/zz/logs/t/stdout"),
        T0,
    ) else {
        panic!("no plain reply");
    };
    assert_eq!(r.status, 404);
    n.stream_done();
}

#[test]
fn events_and_tasks_through_the_leader() {
    let (mut n, _k) = node();
    // hop events: de stroom begint met een ping en het huidige nummer.
    let Reply::Stream { ask, first, .. } =
        handle(&mut n, Port::Leader, &signed(Method::Get, "/v1/events"), T0)
    else {
        panic!("no stream");
    };
    assert_eq!(first, api::PING);
    // Een job plaatsen geeft meldingen: de job, en de taak met zijn event.
    http(&mut n, Port::Leader, wire("POST", "/v1/jobs", JOB));
    let c = n.poll(&ask, T0);
    assert!(
        c.text.contains(r#""name":"web""#) || c.text.contains(r#""job":"web""#),
        "{}",
        c.text
    );
    assert!(!c.done);

    // hop jobs: /v1/tasks met de taken van de eigen agent.
    let Reply::Plain(r) = handle(&mut n, Port::Leader, &signed(Method::Get, "/v1/tasks"), T0)
    else {
        panic!("no plain reply");
    };
    assert_eq!(r.status, 200);
    let body = String::from_utf8(r.body).unwrap();
    assert!(body.contains(r#""tasks_by_agent":{"n1":[{"#), "{body}");
    assert!(body.contains(r#""job_name":"web""#), "{body}");
    // En de capaciteit via de leader.
    let Reply::Plain(r) = handle(
        &mut n,
        Port::Leader,
        &signed(Method::Get, "/v1/agents/n1/capacity"),
        T0,
    ) else {
        panic!("no plain reply");
    };
    assert_eq!(r.status, 200);

    // Het plafond: tot `MAX_STREAMS` stromen mag, de volgende niet.
    for _ in 1..crate::node::MAX_STREAMS {
        let more = handle(&mut n, Port::Leader, &signed(Method::Get, "/v1/events"), T0);
        assert!(matches!(more, Reply::Stream { .. }));
    }
    let Reply::Plain(r) = handle(&mut n, Port::Leader, &signed(Method::Get, "/v1/events"), T0)
    else {
        panic!("a stream over the ceiling was admitted");
    };
    assert_eq!(r.status, 503);
    // Na een afmelding weer wel.
    n.stream_done();
    let again = handle(&mut n, Port::Leader, &signed(Method::Get, "/v1/events"), T0);
    assert!(matches!(again, Reply::Stream { .. }));
}

/// De CORS-koppen op een antwoord, voor elke soort `Reply`.
fn allow_origin(r: &Reply) -> Option<&str> {
    match r {
        Reply::Plain(h) | Reply::Events { head: h, .. } | Reply::Stream { head: h, .. } => {
            h.header("Access-Control-Allow-Origin")
        }
    }
}

#[test]
fn the_dashboard_gets_cors_on_every_agent_answer() {
    let (mut n, _k) = node();
    http(&mut n, Port::Leader, wire("POST", "/v1/jobs", JOB));
    // Een /v1/-route op de agent-poort gaat in-proces naar de leader; ook
    // dat antwoord draagt de koppen, anders gooit de browser het weg.
    for target in [
        "/v1/status",
        "/v1/agents",
        "/v1/jobs",
        "/v1/jobs/web/status",
        "/v1/agents/n1/capacity",
        "/leader",
    ] {
        let r = handle(&mut n, Port::Agent, &signed(Method::Get, target), T0);
        assert_eq!(allow_origin(&r), Some("*"), "{target}: {r:?}");
        let Reply::Plain(p) = &r else {
            panic!("{target}: not a plain answer");
        };
        assert_eq!(
            p.status,
            200,
            "{target}: {:?}",
            core::str::from_utf8(&p.body)
        );
    }
    // De takentabel van het dashboard: de taak van web op n1.
    let Reply::Plain(p) = handle(
        &mut n,
        Port::Agent,
        &signed(Method::Get, "/v1/jobs/web/status"),
        T0,
    ) else {
        panic!("no plain reply");
    };
    let v = types::json::parse(&p.body).unwrap();
    let by = v.as_object().unwrap().get("tasks_by_agent").unwrap();
    assert_eq!(
        by.as_object()
            .unwrap()
            .get("n1")
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        1
    );
    // De kop van een stroom (SSE) ook.
    let r = handle(&mut n, Port::Agent, &signed(Method::Get, "/v1/events"), T0);
    assert!(matches!(r, Reply::Stream { .. }), "{r:?}");
    assert_eq!(allow_origin(&r), Some("*"));
    n.stream_done();
    // En een weigering: ongetekend is 401, met de koppen.
    let r = handle(
        &mut n,
        Port::Agent,
        &Request::new(Method::Get, "/v1/jobs", b""),
        T0,
    );
    assert_eq!(allow_origin(&r), Some("*"));
    // De leader-poort is geen browserpoort: daar geen koppen, zoals in Go.
    let r = handle(&mut n, Port::Leader, &signed(Method::Get, "/v1/status"), T0);
    assert_eq!(allow_origin(&r), None);
}

// ---- De herstart van Hop: de staat bij de kern ----------------------------------

const SECOND: u64 = types::time::SECOND;

/// Een node met web geplaatst in slot 1, en een nieuw image van Hop op de server.
fn placed_for_a_restart() -> (TestNode, FakeKern) {
    let k = FakeKern::new();
    let sys = KernSys::new(k.client());
    let mut n = Node::new(&cfg(), sys, MemImages::new(restart_images()), T0);
    http(&mut n, Port::Leader, wire("POST", "/v1/jobs", JOB));
    assert!(k.0.borrow().slots[&1].placed);
    n.take_lines();
    (n, k)
}

fn restart_images() -> BTreeMap<String, Vec<u8>> {
    let mut images = BTreeMap::new();
    images.insert(String::from("http://images/web.elf"), ELF.to_vec());
    images.insert(
        String::from("http://images/agentd-hopos"),
        b"\x7fELF-a-new-hop".to_vec(),
    );
    images
}

/// De volgende Hop over dezelfde kern, zoals de kern hem in slot 2 zet.
/// De overname zoals de start hem doet: de staat lezen
/// ([`crate::read_state`], over een eigen verbinding met `k`), dan
/// [`Node::restore`].
pub(crate) fn restore<S, I>(
    n: &mut Node<S, I>,
    k: &FakeKern,
    now: u64,
) -> Result<Kept, crate::Fatal>
where
    S: runner::SystemApi + agent::Store,
    I: Images,
{
    let state = block_on(crate::read_state(&mut KernSys::new(k.client())))?;
    block_on(n.restore(state, now))
}

fn next_hop(k: &FakeKern) -> TestNode {
    let sys = KernSys::new(k.client());
    let mut n = Node::new(&cfg(), sys, MemImages::new(restart_images()), T0);
    n.take_lines();
    n
}

fn puts(k: &FakeKern) -> u32 {
    k.0.borrow().state_puts
}

#[test]
fn the_state_reaches_the_kernel_only_when_a_next_hop_reads_it() {
    let (mut n, k) = placed_for_a_restart();
    // De tik schrijft niets: het blob heeft alleen een lezer na HOP_RESTART.
    for t in 1..=12 {
        tick(&mut n, T0 + t * SECOND);
    }
    assert_eq!(puts(&k), 0);
    // De stop-bel (en zo ook de herstart en het vertrek): één keer, alles.
    block_on(n.on_stop(T0 + 13 * SECOND));
    assert_eq!(puts(&k), 1);
    let blob = String::from_utf8(k.0.borrow().state.clone()).unwrap();
    assert!(blob.contains("\"web\""), "{blob}");
    assert!(
        blob.contains("\"leader\""),
        "standalone: the leader's jobs travel along"
    );
}

#[test]
fn a_restarted_hop_adopts_what_the_kernel_still_runs() {
    let (mut n, k) = placed_for_a_restart();
    block_on(n.on_stop(T0 + SECOND));
    let id = n.agent().tasks().next().unwrap().id.clone();
    drop(n);

    let mut again = next_hop(&k);
    let kept = restore(&mut again, &k, T0 + 2 * SECOND).unwrap();
    assert_eq!(kept, Kept::Adopted(1));
    assert!(!kept.is_clean(), "no init jobs over an adopted state");
    let lines = again.take_lines();
    assert!(
        lines
            .iter()
            .any(|l| l == "hop: adopted 1 running cage(s) from the kernel's state HOP_ADOPTED n=1"),
        "{lines:?}"
    );
    // De veger laat de overgenomen kooi staan.
    block_on(again.sweep_strays()).unwrap();
    assert_eq!(k.0.borrow().slots.len(), 1);
    assert_eq!(again.runner().slot_of(&id), Some(runner::Slot(1)));
    let t = again.agent().task(&id).unwrap();
    assert_eq!((t.state, t.pid), (types::TaskState::Running, 1));
    // De standalone leader kent zijn job weer en telt de taak als geplaatst:
    // geen tweede plaatsing, ook niet na zijn eigen tik.
    let (_, jobs) = http(&mut again, Port::Leader, wire("GET", "/v1/jobs", ""));
    assert!(jobs.contains("\"web\""), "{jobs}");
    tick(&mut again, T0 + 12 * SECOND);
    tick(&mut again, T0 + 23 * SECOND);
    assert_eq!(k.0.borrow().slots.len(), 1, "no second web");
    assert!(
        !k.0.borrow().ops.contains(&PrivOp::StopSlot.op()),
        "nothing was stopped"
    );
    placed_matches_the_agent(&mut again);
    // De init-jobs zaaien niet in een leader met jobs.
    let jobs = crate::init_jobs(&format!("[{JOB}]")).unwrap();
    assert_eq!(block_on(again.seed_init_jobs(jobs, T0)), Ok(0));
}

#[test]
fn a_task_whose_slot_stopped_is_not_adopted_and_placed_again() {
    let (mut n, k) = placed_for_a_restart();
    block_on(n.on_stop(T0 + SECOND));
    drop(n);
    // De app viel weg terwijl Hop herstartte: het slot is leeg.
    k.0.borrow_mut().slots.clear();

    let mut again = next_hop(&k);
    assert_eq!(
        restore(&mut again, &k, T0 + 2 * SECOND),
        Ok(Kept::Adopted(0))
    );
    let lines = again.take_lines();
    assert!(
        lines.iter().any(|l| l.contains("HOP_ADOPTED n=0")),
        "{lines:?}"
    );
    assert!(
        lines.iter().any(|l| l.contains("HOP_ADOPT_SKIPPED n=1")),
        "{lines:?}"
    );
    // De leader kent de job nog, ziet hem niet geplaatst, en plaatst hem
    // meteen opnieuw (de registratie na de overname reconcilet): een nieuwe
    // taak die op zijn image wacht, geen overgenomen kooi.
    assert!(
        again.agent().tasks().all(|t| t.pid == 0),
        "{:?}",
        again.agent().tasks().collect::<Vec<_>>()
    );
    tick(&mut again, T0 + 12 * SECOND);
    assert!(k.0.borrow().slots[&1].placed, "web placed again");
    placed_matches_the_agent(&mut again);
}

#[test]
fn the_own_slot_of_hop_is_never_adopted() {
    // Een staat die het slot van Hop zelf noemt (slot 2 in deze config):
    // dat draait altijd, en is nooit een taak. Een slot dat stroomt of al
    // van een ander is, toetst de runner (`runner/src/tests.rs`).
    let (mut n, k) = placed_for_a_restart();
    block_on(n.on_stop(T0 + SECOND));
    let id = n.agent().tasks().next().unwrap().id.clone();
    drop(n);
    let blob = String::from_utf8(k.0.borrow().state.clone()).unwrap();
    assert_eq!(blob.matches("\"pid\":1").count(), 1, "{blob}");
    k.0.borrow_mut().state = blob.replace("\"pid\":1", "\"pid\":2").into_bytes();
    let mut again = next_hop(&k);
    assert_eq!(
        restore(&mut again, &k, T0 + 2 * SECOND),
        Ok(Kept::Adopted(0))
    );
    assert_eq!(again.runner().slot_of(&id), None);
    assert!(again.agent().tasks().all(|t| t.pid != 2));
}

#[test]
fn an_unreadable_state_stops_hop_before_the_sweep() {
    let (n, k) = placed_for_a_restart();
    drop(n);
    k.0.borrow_mut().state = b"{\"version\":1,\"tasks\":{}}".to_vec();
    let mut again = next_hop(&k);
    let f = restore(&mut again, &k, T0 + 2 * SECOND).unwrap_err();
    assert_eq!(f.code, abi::hopabi::EXIT_INTERNAL);
    assert!(f.why.contains("unreadable"), "{f:?}");
    // Niet leeg begonnen: de binary stopt Hop, de veger komt niet aan de
    // beurt en de app draait door tot de watchdog de node reset.
    assert!(k.0.borrow().slots[&1].placed, "web runs on");
    assert!(!k.0.borrow().ops.contains(&PrivOp::StopSlot.op()));
    // Ook de staat van de leader in het blob: standalone zouden de jobs weg zijn.
    k.0.borrow_mut().state = br#"{"version":2,"jobs":{},"tasks":{},"leader":"{nee"}"#.to_vec();
    let f = restore(&mut next_hop(&k), &k, T0).unwrap_err();
    assert!(f.why.contains("the leader's state"), "{f:?}");
    // Niets: een schone start.
    let k = FakeKern::new();
    assert_eq!(restore(&mut next_hop(&k), &k, T0), Ok(Kept::Clean));
}

#[test]
fn the_stop_bell_hands_the_last_state_to_the_kernel() {
    let (mut n, k) = placed_for_a_restart();
    // Geen tik sinds de plaatsing: alleen de stop-bel legt hem nog neer.
    assert!(k.0.borrow().state.is_empty());
    block_on(n.on_stop(T0 + SECOND / 2));
    let blob = String::from_utf8(k.0.borrow().state.clone()).unwrap();
    assert!(blob.contains("\"web\""), "{blob}");
    let lines = n.take_lines();
    assert!(
        lines
            .iter()
            .any(|l| l.contains("state of 1 task(s) handed to the kernel")
                && l.ends_with("HOP_STOPPING")),
        "{lines:?}"
    );
    // En de volgende neemt hem over.
    assert_eq!(
        restore(&mut next_hop(&k), &k, T0 + SECOND),
        Ok(Kept::Adopted(1))
    );
}

#[test]
fn restart_with_the_same_image() {
    let (mut n, k) = placed_for_a_restart();
    k.0.borrow_mut().restart_ok = true;
    let (status, body) = http(&mut n, Port::Agent, wire("POST", "/restart", ""));
    assert_eq!(status, 202, "{body}");
    {
        let st = k.0.borrow();
        assert_eq!(st.restarts, [(0, String::new(), 0)]);
        // De staat ging vlak vóór de vraag naar de kern, zonder tik.
        let at = |op: u8| st.ops.iter().rposition(|&o| o == op).unwrap();
        assert!(at(PrivOp::StatePut.op()) < at(PrivOp::HopRestart.op()));
        assert!(String::from_utf8_lossy(&st.state).contains("\"web\""));
    }
    let lines = n.take_lines();
    assert!(
        lines
            .iter()
            .any(|l| l == "hop: restart of Hop requested (same image) HOP_RESTART"),
        "{lines:?}"
    );
    assert!(
        lines.iter().any(|l| l
            == "hop: the kernel took the restart; this Hop stops now and the next one adopts its cages HOP_RESTART_ACCEPTED"),
        "{lines:?}"
    );
}

#[test]
fn restart_with_a_new_image_streams_it_raw_first() {
    let (mut n, k) = placed_for_a_restart();
    k.0.borrow_mut().restart_ok = true;
    let sum = "ab".repeat(32);
    let body = format!(r#"{{"url":"http://images/agentd-hopos","sha256":"{sum}"}}"#);
    let (status, reply) = http(&mut n, Port::Agent, wire("POST", "/restart", &body));
    assert_eq!(status, 202, "{reply}");
    let st = k.0.borrow();
    // Het image kwam in slot 2 onder de jobnaam van de kern, en de kern nam
    // het over (het slot is weer vrij).
    assert_eq!(st.restarts, [(2, sum, 0)]);
    assert_eq!(st.slots.keys().copied().collect::<Vec<_>>(), [1]);
    let start = PrivOp::StartSlot.op();
    let raw = st
        .frames
        .iter()
        .filter(|f| f.windows(15).any(|w| w == b"hopos.hop-image"));
    assert_eq!(raw.count(), 1, "one raw slot for the image");
    assert!(st.ops.contains(&start));
    drop(st);
    assert!(n.take_lines().iter().any(
        |l| l == "hop: restart of Hop requested (image http://images/agentd-hopos) HOP_RESTART"
    ));
}

#[test]
fn a_refused_restart_is_a_502_and_cleans_the_image_slot() {
    let (mut n, k) = placed_for_a_restart();
    // restart_ok staat uit: de kern weigert.
    let sum = "cd".repeat(32);
    let body = format!(r#"{{"url":"http://images/agentd-hopos","sha256":"{sum}"}}"#);
    let (status, reply) = http(&mut n, Port::Agent, wire("POST", "/restart", &body));
    assert_eq!(status, 502, "{reply}");
    assert!(reply.contains("kernel refused the restart"), "{reply}");
    assert!(n.take_lines().iter().any(|l| {
        l.starts_with("hop: restart of Hop failed: kernel refused the restart")
            && l.ends_with("HOP_RESTART_FAIL")
    }));
    assert_eq!(
        k.0.borrow().slots.keys().copied().collect::<Vec<_>>(),
        [1],
        "the image slot is gone, web runs on"
    );
    // Een image dat niet bestaat: geen staat en geen vraag aan de kern.
    let before = k.0.borrow().ops.len();
    let body = format!(r#"{{"url":"http://images/nope","sha256":"{sum}"}}"#);
    let (status, _) = http(&mut n, Port::Agent, wire("POST", "/restart", &body));
    assert_eq!(status, 502);
    assert!(!k.0.borrow().ops[before..].contains(&PrivOp::HopRestart.op()));
}

/// Geen net: een doorgifte kan hier niet (de herstart is een gewoon antwoord).
struct NoNet;

impl crate::fetch::Connect for NoNet {
    type Conn = Mem;
    async fn connect(&mut self, _ip: [u8; 4], _port: u16) -> Result<Mem, String> {
        Err(String::from("no network in this test"))
    }
}

/// 22-10, `qemu-test-hop-restart.sh`: het 202 op `POST /restart` kwam nooit
/// aan, want de kern stopte Hop 500 ms na zijn OK. Nu vertrekt Hop zelf, en
/// pas als zijn antwoord de deur uit is: de werker en de eigenaar om de
/// beurt zoals op de app-core, met een bel die nooit gaat.
#[test]
fn the_restart_reply_is_out_before_hop_leaves() {
    use crate::restart::{Departure, depart};
    let (mut n, k) = placed_for_a_restart();
    k.0.borrow_mut().restart_ok = true;
    // Twee werkers: de pool is niet vol, dus alleen de vlag sluit.
    let pool: Handoff<Mem> = Handoff::new(2);
    let hub = Hub::new(1);
    let leaving = core::cell::Cell::new(false);
    let out = Rc::new(RefCell::new(Vec::new()));
    // Keep-alive: zonder de vlag bleef de verbinding open tot de leestermijn.
    let mut raw = wire("POST", "/restart", "");
    let at = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    raw.splice(at..at, b"\r\nConnection: keep-alive".iter().copied());
    pool.give(Mem {
        input: raw,
        at: 0,
        out: out.clone(),
    })
    .unwrap_or_else(|_| panic!("a free worker"));

    let mut client = crate::client::Client::new(
        NoNet,
        crate::fetch::IpOnly,
        applib::rand::Rng::from_seed(b"t", || 0),
        || None,
    );
    let mut none = NoStreams;
    let written_at_leave = Rc::new(RefCell::new(None));
    let why = {
        let mut worker = pin!(async {
            let conn = pool.take(0).await;
            let out = crate::forward::serve(
                hop_http::Turn::New(conn),
                async |req: Request| hub.ask_routed(0, Port::Agent, req).await,
                &mut none,
                &mut client,
                Port::Agent,
                || pool.none_free() || leaving.get(),
            )
            .await
            .unwrap();
            // De vlag sloot de verbinding: niets gaat terug naar het park.
            assert!(matches!(out, leanhttp::Outcome::Closed));
            pool.free(0);
        });
        let mut owner = pin!(async {
            hub.wait().await;
            let (slot, q) = hub.next().unwrap();
            let Question::Http(port, req) = q else {
                panic!("{q:?}")
            };
            let answer = match n.handle_routed(port, &req, T0).await.unwrap() {
                crate::forward::Routed::Reply(r) => Answer::Reply(r),
                crate::forward::Routed::Forward(f) => Answer::Forward(f),
            };
            assert!(n.take_leaving(), "the kernel took it: leave");
            leaving.set(true);
            hub.answer(slot, answer);
            let why = depart(
                pool.freed(slot),
                core::future::pending::<()>(),
                core::future::pending::<()>(),
            )
            .await;
            *written_at_leave.borrow_mut() = Some(String::from_utf8(out.borrow().clone()).unwrap());
            n.leave(T0 + SECOND / 10, why).await;
            why
        });
        let mut cx = Context::from_waker(Waker::noop());
        let mut why = None;
        let mut worker_done = false;
        for _ in 0..10_000 {
            if !worker_done {
                worker_done = worker.as_mut().poll(&mut cx).is_ready();
            }
            if let Poll::Ready(w) = owner.as_mut().poll(&mut cx) {
                why = Some(w);
                break;
            }
        }
        why
    };
    assert_eq!(
        why,
        Some(Departure::Replied),
        "left without a bell, after the reply"
    );
    let text = written_at_leave.borrow().clone().unwrap();
    assert!(text.starts_with("HTTP/1.1 202"), "{text}");
    assert!(text.contains("Connection: close"), "{text}");
    let lines = n.take_lines();
    assert!(
        lines.iter().any(|l| l
            == "hop: the restart reply is out; leaving for the new Hop HOP_RESTART_LEAVING why=replied"),
        "{lines:?}"
    );
    assert!(
        lines.iter().any(|l| l
            .starts_with("hop: leaving for the restart; state of 1 task(s) handed to the kernel")
            && l.ends_with("HOP_STOPPING")),
        "{lines:?}"
    );
    assert_eq!(k.0.borrow().restarts.len(), 1);
    assert!(String::from_utf8_lossy(&k.0.borrow().state).contains("\"web\""));
}

#[test]
fn the_bell_or_the_grace_ends_the_wait_for_the_reply() {
    use crate::restart::{Departure, depart};
    let never = || core::future::pending::<()>();
    let now = || core::future::ready(());
    assert_eq!(block_on(depart(never(), never(), now())), Departure::Bell);
    assert_eq!(
        block_on(depart(never(), now(), never())),
        Departure::GraceOver
    );
    assert_eq!(
        block_on(depart(now(), never(), now())),
        Departure::Bell,
        "the bell wins"
    );
}

// ---- De logs van de kern en van Hop zelf ----------------------------------------

#[test]
fn the_kernel_log_reaches_kern_on_the_agent_and_through_the_leader() {
    let (mut n, k) = node();
    k.0.borrow_mut().console.extend([
        b"HOPOS_BOOT v3.0.17".to_vec(),
        b"HOPOS_TICK 1 late_ms=0".to_vec(),
    ]);
    pump(&mut n, T0 + SECOND);
    assert!(k.0.borrow().console.is_empty(), "pumped until empty");
    let (status, body) = http(&mut n, Port::Agent, wire("GET", "/logs/kern/stdout", ""));
    assert_eq!(status, 200, "{body}");
    assert!(
        body.contains("HOPOS_BOOT v3.0.17") && body.contains("HOPOS_TICK 1"),
        "{body}"
    );
    // Via de leader, zoals het dashboard hem vraagt: de levende tail.
    let dash = signed(Method::Get, "/v1/agents/n1/logs/kern/stdout");
    let Reply::Stream { ask, .. } = handle(&mut n, Port::Leader, &dash, T0) else {
        panic!("the dashboard's kern log is no live tail");
    };
    let c = n.poll(&ask, T0);
    assert_eq!(
        (c.text.as_str(), c.seq, c.done),
        (
            "data: HOPOS_BOOT v3.0.17\n\ndata: HOPOS_TICK 1 late_ms=0\n\n",
            2,
            false
        )
    );
    // En hij loopt door: een nieuwe regel van de kern komt er als enige bij.
    k.0.borrow_mut().console.push_back(b"HOPOS_TICK 2".to_vec());
    pump(&mut n, T0 + 2 * SECOND);
    let again = Ask::Logs {
        task_id: String::from("kern"),
        stream: api::LogStream::Stdout,
        seq: c.seq,
    };
    let c2 = n.poll(&again, T0 + 2 * SECOND);
    assert_eq!(
        (c2.text.as_str(), c2.done),
        ("data: HOPOS_TICK 2\n\n", false)
    );
    n.stream_done();
}

#[test]
fn hop_keeps_its_own_lines_in_the_ring_of_hop() {
    let (mut n, k) = node();
    // Elke regel van Hop (de node en de taken van de binary) staat op de
    // console als een regel van zijn slot (2 in deze toetsen), en de pomp zet
    // hem in de ring van `hop`, zonder het voorvoegsel.
    k.0.borrow_mut().console.extend([
        b"slot 2: hop: leader for cluster HOP_LEADER".to_vec(),
        b"slot 2: hop: agent up node=n1 HOP_UP".to_vec(),
    ]);
    pump(&mut n, T0);
    let (status, body) = http(&mut n, Port::Agent, wire("GET", "/logs/hop/stdout", ""));
    assert_eq!(status, 200, "{body}");
    assert!(
        body.contains("HOP_LEADER") && body.contains("HOP_UP") && !body.contains("slot 2:"),
        "{body}"
    );
    let snap = signed(Method::Get, "/v1/agents/n1/logs/hop/stdout?follow=0");
    let Reply::Events { lines, .. } = handle(&mut n, Port::Leader, &snap, T0) else {
        panic!("no snapshot of hop");
    };
    assert_eq!(
        lines.last().map(String::as_str),
        Some("hop: agent up node=n1 HOP_UP")
    );
}

// ---- Een kern die bij de start niet antwoordt: hard falen (24-10) ----------------

/// Een meting van een NTP-server voor [`crate::sntp::apply`].
fn sample() -> crate::sntp::Sample {
    crate::sntp::Sample {
        unix_ns: 1_790_000_000_000_000_000,
        at: 1_000,
        delay_ns: 5_000,
        stratum: 1,
    }
}

#[test]
fn a_silent_kernel_after_the_start_stops_hop() {
    // Besluit H1: ook na de start is een call zonder antwoord fataal, geen
    // meting die niet telt en geen poll die het later nog eens vraagt.
    let (mut n, k) = node();
    http(&mut n, Port::Leader, wire("POST", "/v1/jobs", JOB));
    tick(&mut n, T0 + SECOND);
    k.0.borrow_mut().drop_calls = 2;
    let f = block_on(n.tick(T0 + 20 * SECOND)).unwrap_err();
    assert_eq!(f.code, abi::hopabi::EXIT_KERNEL);
    assert!(f.why.contains("SLOT_STATUS"), "{f:?}");
}

#[test]
fn a_kernel_that_refuses_set_clock_stops_hop() {
    use crate::sntp::apply;
    let k = FakeKern::new();
    k.0.borrow_mut().clock_refused = true;
    let mut sys = KernSys::new(k.client());
    // De kern mag hem nooit weigeren.
    let set = block_on(apply(&mut sys, &sample(), 2_000));
    assert!(matches!(set, Err(runner::SysError::Refused(_))), "{set:?}");
}

#[test]
fn a_silent_kernel_on_set_clock_stops_hop() {
    use crate::sntp::apply;
    let k = FakeKern::new();
    let mut sys = KernSys::new(k.client());
    // Geen antwoord (de client herhaalt één keer, dus twee calls weg): bij
    // de start en daarna hetzelfde, een fout (besluit H1).
    k.0.borrow_mut().drop_calls = 2;
    let set = block_on(apply(&mut sys, &sample(), 2_000));
    assert!(
        matches!(set, Err(runner::SysError::Unreachable(_))),
        "{set:?}"
    );
    // En als de kern antwoordt: de tijd van de sample op het moment van nu.
    let set = block_on(apply(&mut sys, &sample(), 2_000));
    assert_eq!(set, Ok(1_790_000_000_000_001_000));
    assert_eq!(k.0.borrow().clock, 1_790_000_000_000_001_000);
}

#[test]
fn a_restarted_hop_trusts_the_clock_its_predecessor_set() {
    // Een Hop draait alleen met een gezette klok (de start stopt anders),
    // dus zijn staat zegt het, en de volgende meet niet eerst zelf.
    let (mut n, k) = placed_for_a_restart();
    block_on(n.on_stop(T0 + SECOND));
    let state = block_on(crate::read_state(&mut KernSys::new(k.client())));
    assert!(
        state.unwrap().unwrap().clock,
        "the kernel's clock is trusted, no SNTP first"
    );
}

#[test]
fn a_silent_kernel_at_the_restore_stops_hop_before_the_sweep() {
    let (mut n, k) = placed_for_a_restart();
    block_on(n.on_stop(T0 + SECOND));
    drop(n);
    k.0.borrow_mut().drop_calls = 2;
    let mut again = next_hop(&k);
    let f = restore(&mut again, &k, T0 + 2 * SECOND).unwrap_err();
    assert_eq!(f.code, abi::hopabi::EXIT_KERNEL);
    assert!(f.why.contains("did not answer STATE_GET"), "{f:?}");
    // Niets gestopt en niets overgenomen: de binary stopt Hop hier
    // (`HOP_FATAL step=restore`), de veger komt niet aan de beurt.
    assert_eq!(again.agent().tasks().count(), 0);
    assert!(k.0.borrow().slots[&1].placed, "web runs on");
    assert!(!k.0.borrow().ops.contains(&PrivOp::StopSlot.op()));
}

/// Een node waarvan de kern nog `free` bytes voor partities heeft, terwijl de
/// boekhouding van Hop 1 GiB telt: een som die past en een gat dat te klein is.
fn full_kernel(free: u64) -> (TestNode, FakeKern) {
    let (n, k) = node();
    k.0.borrow_mut().memory = free;
    (n, k)
}

/// Hoe vaak Hop de kern om een slot vroeg.
fn start_slots(k: &FakeKern) -> usize {
    let start = PrivOp::StartSlot.op();
    k.0.borrow().ops.iter().filter(|o| **o == start).count()
}

/// De lus van 19-08 (LicheeRV), en weer in Rust tot 22-12: een job die in de
/// som past en niet in het gat, werd zonder pauze geweigerd, teruggegeven en
/// weer geplaatst. Nu één start per stap van de ene timer.
#[test]
fn a_job_the_kernel_refuses_starts_once_per_timer_step() {
    let (mut n, k) = full_kernel(16 << 20);
    let (status, _) = http(&mut n, Port::Leader, wire("POST", "/v1/jobs", JOB));
    assert_eq!(status, 201);
    assert_eq!(start_slots(&k), 1, "one start, then the timer");
    // Vijf minuten tikken: 1, 2, 4, 8, 16 en dan om de 30 s (jitter: minstens
    // de helft), en geen vangnet-reconcile die ertussendoor start.
    let mut per_minute = Vec::new();
    for s in 1..=300u64 {
        let before = start_slots(&k);
        block_on(n.tick(T0 + s * types::time::SECOND)).unwrap();
        block_on(n.settle(T0 + s * types::time::SECOND));
        assert!(start_slots(&k) - before <= 1, "second {s}");
        if s % 60 == 0 {
            per_minute.push(start_slots(&k));
        }
    }
    assert!((6..=9).contains(&per_minute[0]), "{per_minute:?}");
    assert!(per_minute[4] - per_minute[3] <= 4, "{per_minute:?}");
    // Er komt plek: de volgende stap plaatst hem.
    k.0.borrow_mut().memory = 1 << 30;
    for s in 301..=331u64 {
        block_on(n.tick(T0 + s * types::time::SECOND)).unwrap();
        block_on(n.settle(T0 + s * types::time::SECOND));
    }
    assert_eq!(k.0.borrow().slots.len(), 1);
    let (_, body) = http(&mut n, Port::Agent, wire("GET", "/tasks", ""));
    assert!(body.contains(r#""state":"running""#), "{body}");
}

/// Een nieuwe versie van een wachtende job start meteen, en een verwijderde
/// komt niet terug.
#[test]
fn a_new_version_does_not_wait_for_the_timer() {
    let (mut n, k) = full_kernel(16 << 20);
    http(&mut n, Port::Leader, wire("POST", "/v1/jobs", JOB));
    // Dezelfde spec opnieuw: de kern zegt hetzelfde, dus hij wacht.
    http(&mut n, Port::Leader, wire("POST", "/v1/jobs", JOB));
    assert_eq!(start_slots(&k), 1);
    // Kleiner, en dan past hij: geen wachttijd.
    let small = JOB.replace("33554432", "8388608");
    let (status, _) = http(&mut n, Port::Leader, wire("POST", "/v1/jobs", &small));
    assert_eq!(status, 200);
    assert_eq!((start_slots(&k), k.0.borrow().slots.len()), (2, 1));

    let (mut n, k) = full_kernel(16 << 20);
    http(&mut n, Port::Leader, wire("POST", "/v1/jobs", JOB));
    http(&mut n, Port::Leader, wire("DELETE", "/v1/jobs/web", ""));
    for s in 1..=60u64 {
        block_on(n.tick(T0 + s * types::time::SECOND)).unwrap();
        block_on(n.settle(T0 + s * types::time::SECOND));
    }
    assert_eq!(start_slots(&k), 1);
}

/// Een download die mislukt, valt terug op dezelfde timer: twee pogingen
/// meteen (een val herstart de eerste keer direct), en dan één per stap.
#[test]
fn a_failed_download_starts_once_per_timer_step() {
    let (mut n, _k) = node();
    let gone = JOB.replace("web.elf", "gone.elf");
    http(&mut n, Port::Leader, wire("POST", "/v1/jobs", &gone));
    let failed = |n: &mut TestNode| {
        let lines = n.take_lines();
        lines
            .iter()
            .filter(|l| l.contains("HOP_JOB_FAILED"))
            .count()
    };
    assert_eq!(failed(&mut n), 2);
    let mut total = 0;
    for s in 1..=60u64 {
        block_on(n.tick(T0 + s * types::time::SECOND)).unwrap();
        block_on(n.settle(T0 + s * types::time::SECOND));
        let now = failed(&mut n);
        assert!(now <= 1, "second {s}");
        total += now;
    }
    assert!((5..=8).contains(&total), "{total}");
}

// ---- Gezondheidscontroles ----

/// Wat de nep-app op een controle doet.
#[derive(Clone, Copy, PartialEq)]
enum App {
    /// Antwoordt met deze status.
    Says(u16),
    /// Neemt de verbinding aan en antwoordt nooit.
    Hangs,
}

/// De adressen die Hop vroeg.
type Asked = Rc<RefCell<Vec<([u8; 4], u16)>>>;

/// De app achter elk adres, en welk adres er gevraagd werd.
#[derive(Clone)]
struct AppNet(Rc<Cell<App>>, Asked);

struct AppConn(App, usize);

impl AsyncRead for AppConn {
    fn poll_read(&mut self, _: &mut Context<'_>, buf: &mut [u8]) -> Poll<Result<usize, IoError>> {
        let App::Says(status) = self.0 else {
            return Poll::Pending;
        };
        let all = format!("HTTP/1.1 {status} X\r\nContent-Length: 0\r\n\r\n");
        let rest = &all.as_bytes()[self.1..];
        let n = rest.len().min(buf.len());
        buf[..n].copy_from_slice(&rest[..n]);
        self.1 += n;
        Poll::Ready(Ok(n))
    }
}

impl AsyncWrite for AppConn {
    fn poll_write(&mut self, _: &mut Context<'_>, buf: &[u8]) -> Poll<Result<usize, IoError>> {
        Poll::Ready(Ok(buf.len()))
    }
}

impl Close for AppConn {
    fn poll_close(&mut self, _: &mut Context<'_>) -> Poll<Result<(), IoError>> {
        Poll::Ready(Ok(()))
    }
}

impl crate::Connect for AppNet {
    type Conn = AppConn;
    async fn connect(&mut self, ip: [u8; 4], port: u16) -> Result<AppConn, String> {
        self.1.borrow_mut().push((ip, port));
        Ok(AppConn(self.0.get(), 0))
    }
}

/// De termijn van een controle: om zodra de test het zegt.
#[derive(Clone)]
struct Limit(Rc<Cell<bool>>);

impl crate::mail::Nap for Limit {
    async fn nap(&self, _: Duration) {
        core::future::poll_fn(|_| match self.0.get() {
            true => Poll::Ready(()),
            false => Poll::Pending,
        })
        .await;
    }
}

const CHECKED: &str = r#"{"name":"web","artifacts":[{"url":"http://images/web.elf"}],"cpu_shares":1024,"memory_limit":33554432,"ports":{"http":80},"health_check":{"path":"/healthz"}}"#;

/// Eén node met een app die een controle heeft.
struct Bench {
    n: TestNode,
    k: FakeKern,
    app: Rc<Cell<App>>,
    asked: Asked,
    now: u64,
}

impl Bench {
    fn new() -> Self {
        let (mut n, k) = node();
        http(&mut n, Port::Leader, wire("POST", "/v1/jobs", CHECKED));
        Self {
            n,
            k,
            app: Rc::new(Cell::new(App::Says(200))),
            asked: Rc::default(),
            now: T0,
        }
    }

    /// Eén seconde: de tik, de downloads, en de controles die eruit komen.
    /// Van een app die hangt, loopt de termijn om.
    fn second(&mut self) {
        self.now += types::time::SECOND;
        block_on(self.n.tick(self.now)).unwrap();
        block_on(self.n.settle(self.now));
        for p in self.n.take_probes() {
            let over = self.app.get() == App::Hangs;
            let outcome = block_on(self.check(&p, over));
            let task_id = p.task_id;
            self.n
                .on_mail(crate::mail::Mail::Probed { task_id, outcome }, self.now);
        }
    }

    async fn check(&self, p: &crate::probe::ProbeJob, over: bool) -> agent::Outcome {
        let net = AppNet(self.app.clone(), self.asked.clone());
        let rng = applib::rand::Rng::from_seed(b"probe", || 7);
        let mut client = crate::client::Client::new(net, crate::fetch::IpOnly, rng, || None);
        let limit = Limit(Rc::new(Cell::new(over)));
        crate::probe::check(&mut client, p.ip, &p.probe, &limit).await
    }

    fn seconds(&mut self, n: u64) {
        for _ in 0..n {
            self.second();
        }
    }

    fn task(&self) -> types::Task {
        let mut all = self.n.agent().tasks();
        let t = all.next().unwrap().clone();
        assert!(all.next().is_none());
        t
    }

    fn unhealthy(&mut self) -> usize {
        let lines = self.n.take_lines();
        lines.iter().filter(|l| l.contains("HOP_UNHEALTHY")).count()
    }
}

/// Een app die antwoordt: Hop vraagt zijn slot-adres en zijn poort, om de
/// monitorronde, en laat hem met rust.
#[test]
fn an_app_that_answers_its_health_check_stays() {
    let mut b = Bench::new();
    let id = b.task().id;
    b.seconds(60);
    assert_eq!((b.task().id, b.unhealthy()), (id, 0));
    let asked = b.asked.borrow();
    assert!((11..=13).contains(&asked.len()), "{}", asked.len());
    let slot = u64::try_from(b.task().pid).unwrap();
    assert!(asked.iter().all(|a| *a == (applib::net::slot_ip(slot), 80)));
}

/// Zonder `health_check` vraagt niemand iets.
#[test]
fn a_job_without_a_health_check_is_never_probed() {
    let (mut n, _k) = node();
    http(&mut n, Port::Leader, wire("POST", "/v1/jobs", JOB));
    for s in 1..=60 {
        block_on(n.tick(T0 + s * types::time::SECOND)).unwrap();
        assert!(n.take_probes().is_empty());
    }
}

/// Een app die na een goed antwoord blijft hangen: na drie missers stopt Hop
/// hem en start hij opnieuw, langs dezelfde timer als een crash. Hangt de
/// nieuwe ook, dan is hij in zijn opstartfase, en komt de volgende pas na de
/// opstarttijd plus een langere stap.
#[test]
fn an_app_that_hangs_restarts_on_the_one_timer() {
    let mut b = Bench::new();
    b.seconds(10);
    let first = b.task().id;
    b.app.set(App::Hangs);
    b.seconds(9);
    assert_eq!((b.task().id, b.unhealthy()), (first.clone(), 0));
    b.seconds(7);
    let second = b.task();
    assert_ne!(second.id, first);
    assert_eq!((second.restart_count, b.unhealthy()), (1, 1));
    let stop = PrivOp::StopSlot.op();
    assert!(b.k.0.borrow().ops.contains(&stop), "the slot was stopped");
    assert_eq!(start_slots(&b.k), 2);
    // De opstartfase: 30 s lang telt geen misser.
    b.seconds(29);
    assert_eq!(b.task().id, second.id);
    b.seconds(10);
    assert_eq!((b.task().restart_count, b.unhealthy()), (2, 1));
    // En weer gezond.
    b.app.set(App::Says(200));
    let third = b.task().id;
    b.seconds(60);
    assert_eq!((b.task().id, b.unhealthy()), (third, 0));
}

#[test]
fn an_app_that_recovers_before_the_limit_stays() {
    let mut b = Bench::new();
    b.seconds(10);
    let id = b.task().id;
    for _ in 0..4 {
        b.app.set(App::Says(503));
        b.seconds(10);
        b.app.set(App::Says(200));
        b.seconds(5);
    }
    assert_eq!((b.task().id, b.unhealthy()), (id, 0));
    assert_eq!(start_slots(&b.k), 1);
}

/// Terwijl een controle hangt, tikt de node door: zijn eigen heartbeat, de
/// API en de andere taken; en er komt geen tweede controle bij.
#[test]
fn a_hanging_probe_does_not_hold_up_the_node() {
    let mut b = Bench::new();
    b.app.set(App::Hangs);
    let mut p = Vec::new();
    while p.is_empty() {
        b.now += types::time::SECOND;
        block_on(b.n.tick(b.now)).unwrap();
        p = b.n.take_probes();
    }
    let net = AppNet(b.app.clone(), b.asked.clone());
    let rng = applib::rand::Rng::from_seed(b"probe", || 7);
    let mut client = crate::client::Client::new(net, crate::fetch::IpOnly, rng, || None);
    let over = Rc::new(Cell::new(false));
    let limit = Limit(over.clone());
    let mut cx = Context::from_waker(Waker::noop());
    let mut hanging = pin!(crate::probe::check(
        &mut client,
        p[0].ip,
        &p[0].probe,
        &limit
    ));
    // Twee minuten: ruim voorbij de 30 s waarna de leader een stille agent
    // dood verklaart.
    for _ in 0..120 {
        assert!(hanging.as_mut().poll(&mut cx).is_pending());
        b.now += types::time::SECOND;
        block_on(b.n.tick(b.now)).unwrap();
        assert!(b.n.take_probes().is_empty(), "one probe at a time");
    }
    let (status, body) = http(&mut b.n, Port::Agent, wire("GET", "/v1/status", ""));
    assert_eq!(status, 200);
    assert!(body.contains(r#""agents":1"#), "{body}");
    assert!(body.contains(r#""total_placed":1"#), "{body}");
    // De termijn beëindigt hem.
    over.set(true);
    let got = hanging.as_mut().poll(&mut cx);
    assert_eq!(got, Poll::Ready(agent::Outcome::Http(None)));
}

/// Een nieuwe versie of een delete terwijl een controle loopt: de uitkomst
/// van de oude taak raakt niemand.
#[test]
fn a_task_replaced_during_its_probe_is_left_alone() {
    let mut b = Bench::new();
    b.seconds(10);
    let old = b.task().id;
    let gone = |b: &mut Bench| {
        for _ in 0..5 {
            let mail = crate::mail::Mail::Probed {
                task_id: old.clone(),
                outcome: agent::Outcome::Http(None),
            };
            b.n.on_mail(mail, b.now);
        }
    };
    let v2 = CHECKED.replace("/healthz", "/ready");
    http(&mut b.n, Port::Leader, wire("POST", "/v1/jobs", &v2));
    let new = b.task().id;
    assert_ne!(new, old);
    gone(&mut b);
    assert_eq!((b.task().id, b.unhealthy()), (new, 0));
    http(&mut b.n, Port::Leader, wire("DELETE", "/v1/jobs/web", ""));
    gone(&mut b);
    b.seconds(5);
    assert_eq!(b.n.agent().tasks().count(), 0);
}

/// Een TCP-check vraagt alleen de verbinding; een file-check kan hier niet, en
/// dat zegt `apply`.
#[test]
fn a_tcp_check_connects_and_a_file_check_is_refused() {
    let mut b = Bench::new();
    let p = crate::probe::ProbeJob {
        task_id: String::from("t"),
        ip: [10, 100, 0, 3],
        probe: agent::Probe::Tcp {
            port: 7,
            timeout: 1,
        },
    };
    b.app.set(App::Hangs);
    assert_eq!(block_on(b.check(&p, false)), agent::Outcome::Tcp(true));
    let file = CHECKED.replace(r#""path""#, r#""type":"file","path""#);
    let (status, body) = http(&mut b.n, Port::Leader, wire("POST", "/v1/jobs", &file));
    assert_eq!(status, 400);
    assert!(body.contains("a file check needs a host"), "{body}");
}

// ---- Een download die stilvalt ----

/// Een verbinding die haar stukken met tussenpozen geeft (seconden) en daarna
/// zwijgt of eindigt. De klok loopt een seconde per lees die moet wachten.
struct Drip {
    parts: VecDeque<(u64, Vec<u8>)>,
    hangs: bool,
    clock: Rc<Cell<u64>>,
    due: Option<u64>,
    since: u64,
}

impl AsyncRead for Drip {
    fn poll_read(&mut self, _: &mut Context<'_>, buf: &mut [u8]) -> Poll<Result<usize, IoError>> {
        let now = self.clock.get();
        match self.parts.front_mut() {
            Some((gap, bytes)) if now >= self.since + *gap => {
                let n = bytes.len().min(buf.len());
                buf[..n].copy_from_slice(&bytes[..n]);
                bytes.drain(..n);
                if bytes.is_empty() {
                    self.parts.pop_front();
                    self.since = now;
                }
                return Poll::Ready(Ok(n));
            }
            None if !self.hangs => return Poll::Ready(Ok(0)),
            _ => {}
        }
        if self.due.is_some_and(|d| now >= d) {
            return Poll::Ready(Err(IoError::TimedOut));
        }
        self.clock.set(now + 1);
        Poll::Pending
    }

    fn set_read_timeout(&mut self, t: Option<Duration>) -> Result<(), IoError> {
        self.due = t.map(|t| self.clock.get() + t.as_secs());
        Ok(())
    }
}

impl AsyncWrite for Drip {
    fn poll_write(&mut self, _: &mut Context<'_>, buf: &[u8]) -> Poll<Result<usize, IoError>> {
        Poll::Ready(Ok(buf.len()))
    }
}

impl Close for Drip {
    fn poll_close(&mut self, _: &mut Context<'_>) -> Poll<Result<(), IoError>> {
        Poll::Ready(Ok(()))
    }
}

/// Servers waarvan 10.0.0.1 zijn eerste `hangs` antwoorden halverwege laat
/// vallen; met `gap` seconden tussen de stukken.
struct DripNet {
    hangs: Rc<Cell<u32>>,
    gap: u64,
    clock: Rc<Cell<u64>>,
}

impl crate::Connect for DripNet {
    type Conn = crate::client::Idle<Drip>;
    async fn connect(&mut self, ip: [u8; 4], _: u16) -> Result<Self::Conn, String> {
        let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", ELF.len());
        let mut parts = VecDeque::from([(0, head.into_bytes())]);
        parts.extend(ELF.chunks(8).map(|c| (self.gap, c.to_vec())));
        let hangs = ip == [10, 0, 0, 1] && self.hangs.get() > 0;
        if hangs {
            self.hangs.set(self.hangs.get() - 1);
            parts.truncate(2);
        }
        let drip = Drip {
            parts,
            hangs,
            clock: self.clock.clone(),
            due: None,
            since: self.clock.get(),
        };
        let silence = runner::artifact::SILENCE;
        Ok(crate::client::Idle::new(drip, silence))
    }
}

type DripNode = Node<
    KernSys<applib::sys::Client<hopos_runner::fake::FakeDial, hopos_runner::fake::NeverTimer>>,
    crate::HttpImages<DripNet, crate::fetch::IpOnly>,
>;

fn drip_node(hangs: u32, gap: u64) -> (DripNode, Rc<Cell<u64>>) {
    let clock = Rc::new(Cell::new(0));
    let net = DripNet {
        hangs: Rc::new(Cell::new(hangs)),
        gap,
        clock: clock.clone(),
    };
    let rng = applib::rand::Rng::from_seed(b"drip", || 7);
    let images = crate::HttpImages::new(net, crate::fetch::IpOnly, || None, || 0, rng);
    let sys = KernSys::new(FakeKern::new().client());
    (Node::new(&cfg(), sys, images, T0), clock)
}

fn post(n: &mut DripNode, name: &str, ip: &str) {
    let body = JOB
        .replace("\"web\"", &format!("\"{name}\""))
        .replace("images/", &format!("{ip}/"));
    let mut req = Request::new(Method::Post, "/v1/jobs", body.as_bytes());
    let sig = auth::sign(KEY, "POST", "/v1/jobs", body.as_bytes());
    let sig = String::from_utf8(sig.to_vec()).unwrap();
    req.headers.push((String::from("X-Hop-Auth"), sig));
    block_on(n.handle_routed(Port::Leader, &req, T0)).unwrap();
}

/// Een server die de helft stuurt en dan niets: na de stilte is de start
/// mislukt, de job die erachter wachtte start meteen, en de eerste gaat langs
/// de ene timer. Zonder grens wachtte elke start na hem voor altijd.
#[test]
fn a_download_that_goes_silent_fails_and_lets_the_next_one_in() {
    let (mut n, clock) = drip_node(2, 0);
    post(&mut n, "stil", "10.0.0.1");
    post(&mut n, "ander", "10.0.0.2");
    block_on(n.settle(T0));
    let lines = n.take_lines();
    let at = |what: &str| lines.iter().position(|l| l.contains(what));
    let failed = at("job stil task").expect("the first start fails");
    assert!(lines[failed].contains("HOP_JOB_FAILED"), "{lines:?}");
    let other = at("job ander task").expect("the other job starts");
    assert!(lines[other].contains("HOP_JOB_PLACED"), "{lines:?}");
    assert_eq!(other, failed + 1, "at once after it: {lines:?}");
    // Twee keer 60 s stilte, en niets meer: de derde poging is van de timer.
    assert!((120..=126).contains(&clock.get()), "{}", clock.get());
    let state = |n: &DripNode| {
        let t = n.agent().tasks().find(|t| t.job_name == "stil").unwrap();
        (t.state, t.restart_count)
    };
    assert_eq!(state(&n), (types::TaskState::Failed, 1));
    block_on(n.tick(T0 + types::time::SECOND)).unwrap();
    block_on(n.settle(T0 + types::time::SECOND));
    assert_eq!(state(&n), (types::TaskState::Running, 2));
}

/// Een trage download die vordert, raakt de stilte nooit: hier 50 s tussen
/// twee stukken, en samen ruim over de 60 s.
#[test]
fn a_slow_download_that_moves_is_left_alone() {
    let (mut n, clock) = drip_node(0, 50);
    post(&mut n, "traag", "10.0.0.2");
    block_on(n.settle(T0));
    let t = n.agent().tasks().next().unwrap();
    assert_eq!((t.state, t.restart_count), (types::TaskState::Running, 0));
    assert!(clock.get() >= 180, "{}", clock.get());
}
