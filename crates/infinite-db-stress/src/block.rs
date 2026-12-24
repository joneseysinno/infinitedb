//! The Apartment block: many companies on one machine, over TCP. Can one
//! noisy company slow the others down?

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};

use infinite_db::server::tcp::{read_response_async, write_request_async};
use infinite_db::{
    AccessLevel, AuthToken, EngineRuntime, InfiniteDb, NodeId, OpenOptions, Request, Response,
    Server, ServerConfig, SpaceGrant, SpaceId, TokenAuth,
};
use tokio::net::TcpStream;

use crate::truth::in_scope;
use crate::util::*;

const CLAIMS: u128 = 1000;

fn token(company: usize) -> String {
    format!("company-token-{company:08}")
}

fn own(company: usize, item: u128) -> infinite_db::Claim {
    in_scope(
        &node(company as u128 * BIG + item),
        SpaceId(company as u64 + 1),
    )
}

static QUICK: AtomicBool = AtomicBool::new(false);

fn quick_ack(stream: &TcpStream) {
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::linux::net::TcpStreamExt;
    // SAFETY: `stream` owns the descriptor and outlives this borrow of it;
    // `ManuallyDrop` keeps it from being closed here.
    let same = std::mem::ManuallyDrop::new(unsafe {
        std::net::TcpStream::from_raw_fd(stream.as_raw_fd())
    });
    same.set_quickack(true).unwrap();
}

struct Client(TcpStream);

impl Client {
    async fn open(addr: SocketAddr, company: usize) -> Self {
        let mut client = Self(TcpStream::connect(addr).await.unwrap());
        client.0.set_nodelay(true).unwrap();
        let token = AuthToken::new(token(company).into_bytes());
        assert_eq!(
            client.ask(Request::Hello { token }).await,
            Response::Welcome
        );
        client
    }

    /// The server writes a length, then a body, and leaves Nagle's algorithm
    /// on: the body waits for the client's delayed ACK, about 40 ms. Asking
    /// for quick ACKs hides that, so the rest can be measured.
    async fn ask(&mut self, request: Request) -> Response {
        write_request_async(&mut self.0, &request).await.unwrap();
        // Sending turns quick ACKs off again, so ask after each request.
        if QUICK.load(Relaxed) {
            quick_ack(&self.0);
        }
        read_response_async(&mut self.0).await.unwrap()
    }
}

/// The company behind quiet client `lane` of 100.
fn quiet_company(lane: usize, companies: usize) -> usize {
    1 + lane * (companies - 1) / 100
}

struct World {
    addrs: Vec<SocketAddr>,
    refused: Arc<AtomicUsize>,
}

fn show(what: &str, times: &mut [f64], refused: usize) -> f64 {
    let p99 = percentile(times, 0.99);
    println!(
        "  {what:<34} p50 {:.2}  p99 {p99:.2}  p99.9 {:.2}  max {:.0} ms  ({} requests, {refused} told busy)",
        percentile(times, 0.5),
        percentile(times, 0.999),
        percentile(times, 1.0),
        times.len()
    );
    p99
}

impl World {
    /// 100 quiet companies at a time, each asking 20 times a second for
    /// `secs`: one save in four, the rest lookups. Times count from when a
    /// request was due.
    async fn quiet(&self, companies: usize, secs: u64) -> (Vec<f64>, Vec<f64>) {
        let mut tasks = Vec::new();
        for lane in 0..100usize {
            let company = quiet_company(lane, companies);
            let addr = self.addrs[company % self.addrs.len()];
            let refused = Arc::clone(&self.refused);
            tasks.push(tokio::spawn(async move {
                let mut client = Client::open(addr, company).await;
                let mut rng = Rng(company as u64);
                let (mut reads, mut saves) = (Vec::new(), Vec::new());
                let start = Instant::now() + Duration::from_micros(rng.below(50_000));
                for turn in 0..secs * 20 {
                    let due = start + Duration::from_millis(turn * 50);
                    tokio::time::sleep_until(due.into()).await;
                    let claim = own(company, rng.below(CLAIMS as u64) as u128);
                    let save = turn % 4 == 0;
                    let answer = if save {
                        match client.ask(Request::Assert(Box::new(claim))).await {
                            Response::Ack { .. } => client.ask(Request::Commit).await,
                            other => other,
                        }
                    } else {
                        client.ask(Request::Fetch { id: claim.id() }).await
                    };
                    match answer {
                        Response::Error(infinite_db::ApiError::Busy { .. }) => {
                            refused.fetch_add(1, Relaxed);
                        }
                        Response::Error(err) => panic!("company {company}: {err:?}"),
                        _ => {}
                    }
                    let took = due.elapsed().as_secs_f64() * 1e3;
                    if save {
                        saves.push(took)
                    } else {
                        reads.push(took)
                    }
                }
                (reads, saves)
            }));
        }
        let (mut reads, mut saves) = (Vec::new(), Vec::new());
        for task in tasks {
            let (r, s) = task.await.unwrap();
            reads.extend(r);
            saves.extend(s);
        }
        (reads, saves)
    }

    /// Every database checkpoints after 64 commits. Fresh ones that save at
    /// the same rate all do it in the same instant, which no real server
    /// sees and which looks like a noisy neighbour. Start each somewhere else
    /// in its 64.
    async fn stagger(&self, companies: usize) {
        for lane in 0..100usize {
            let company = quiet_company(lane, companies);
            let mut client = Client::open(self.addrs[company % self.addrs.len()], company).await;
            for item in 0..lane * 64 / 100 {
                client
                    .ask(Request::Assert(Box::new(own(company, item as u128))))
                    .await;
                client.ask(Request::Commit).await;
            }
        }
    }

    async fn measure(&self, what: &str, companies: usize, secs: u64) -> (f64, f64) {
        self.refused.store(0, Relaxed);
        let (mut reads, mut saves) = self.quiet(companies, secs).await;
        let refused = self.refused.load(Relaxed);
        (
            show(&format!("{what}: lookups"), &mut reads, refused),
            show(&format!("{what}: saves"), &mut saves, refused),
        )
    }
}

/// `shared`: one database with a space per company. Otherwise a database
/// and a server per company, all on one engine runtime.
pub fn run(companies: usize, shared: bool) {
    let how = if shared {
        "one shared database"
    } else {
        "a database each"
    };
    println!("\n# apartment block: {companies} companies, {how}");
    let tokio = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let root = tempfile::tempdir().unwrap();
    let engine = EngineRuntime::new(Default::default()).unwrap();
    let options = OpenOptions {
        runtime: Some(engine),
        ..Default::default()
    };
    let auth = |company: usize, auth: TokenAuth| {
        let grant = SpaceGrant {
            space: SpaceId(company as u64 + 1),
            level: AccessLevel::ReadWrite,
        };
        auth.with_token(token(company), vec![grant]).unwrap()
    };
    let config = |auth: TokenAuth, threads: usize| ServerConfig {
        auth: Some(Arc::new(auth)),
        executor_threads: threads,
        ..Default::default()
    };
    let started = Instant::now();
    let mut addrs = Vec::new();
    let mut dbs = Vec::new();
    let mut serve = |db: InfiniteDb, config: ServerConfig| {
        let db = Arc::new(db);
        dbs.push(Arc::clone(&db));
        let server = tokio
            .block_on(Server::bind(([127, 0, 0, 1], 0).into(), db, config, vec![]))
            .unwrap();
        addrs.push(server.local_addr().unwrap());
        tokio.spawn(server.run());
    };
    if shared {
        let db = InfiniteDb::open_with(root.path().join("all"), options).unwrap();
        let mut tokens = TokenAuth::new();
        for company in 0..companies {
            load(&db, (0..CLAIMS).map(|i| own(company, i)).collect(), 1000);
            tokens = auth(company, tokens);
        }
        serve(db, config(tokens, 4));
    } else {
        for company in 0..companies {
            let db = InfiniteDb::open_with(root.path().join(company.to_string()), options.clone())
                .unwrap();
            load(&db, (0..CLAIMS).map(|i| own(company, i)).collect(), 1000);
            serve(db, config(auth(company, TokenAuth::new()), 1));
        }
    }
    let threads = std::fs::read_dir("/proc/self/task").unwrap().count();
    println!(
        "  set up in {:.0} s: {:.0} MiB RAM ({:.1} a company), {threads} threads, {} files open",
        started.elapsed().as_secs_f64(),
        rss_mib(),
        rss_mib() / companies as f64,
        std::fs::read_dir("/proc/self/fd").unwrap().count()
    );
    let world = World {
        addrs,
        refused: Arc::default(),
    };
    tokio.block_on(async {
        // Company 0 asks for company 1's data by id.
        if shared {
            let mut nosy = Client::open(world.addrs[0], 0).await;
            let theirs: NodeId = own(1, 5).id();
            let answer = nosy.ask(Request::Fetch { id: theirs }).await;
            let seen = matches!(&answer, Response::Claims(rows) if !rows.is_empty());
            println!(
                "  company 0 asks for company 1's claim by id: {}",
                if seen { "GETS IT" } else { "refused" }
            );
            let write = nosy.ask(Request::Assert(Box::new(own(1, 5)))).await;
            println!("  company 0 writes into company 1's space: {write:?}");
        }
        for quick in [false, true] {
            QUICK.store(quick, Relaxed);
            let mut one = Client::open(world.addrs[1 % world.addrs.len()], 1).await;
            let mut times = Vec::new();
            for i in 0..100 {
                let start = Instant::now();
                one.ask(Request::Fetch { id: own(1, i).id() }).await;
                times.push(start.elapsed().as_secs_f64() * 1e3);
            }
            let how = if quick {
                "one idle client, quick ACKs"
            } else {
                "one idle client, as it is"
            };
            show(how, &mut times, 0);
        }
        if !shared {
            world.stagger(companies).await;
        }
        let base = world.measure("quiet", companies, 8).await;
        let stop = Arc::new(AtomicBool::new(false));
        let done = Arc::new(AtomicUsize::new(0));
        let mut noisy = Vec::new();
        for lane in 0..16u128 {
            let (addr, stop, done) = (world.addrs[0], Arc::clone(&stop), Arc::clone(&done));
            noisy.push(tokio::spawn(async move {
                let mut client = Client::open(addr, 0).await;
                let mut item = lane * 1_000_000;
                while !stop.load(Relaxed) {
                    for _ in 0..200 {
                        item += 1;
                        if let Response::Ack { .. } = client
                            .ask(Request::Assert(Box::new(own(0, item % 50_000))))
                            .await
                        {
                            done.fetch_add(1, Relaxed);
                        }
                    }
                    client.ask(Request::Commit).await;
                    client.ask(Request::SealCut).await;
                }
            }));
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        let loud = world.measure("one noisy", companies, 8).await;
        stop.store(true, Relaxed);
        for task in noisy {
            task.await.unwrap();
        }
        println!(
            "  noisy company wrote {} claims; p99 for the others: lookups ×{:.1}, saves ×{:.1}",
            done.load(Relaxed),
            loud.0 / base.0,
            loud.1 / base.1
        );
        // Company 0 opens connections and says nothing.
        let mut idle = Vec::new();
        for _ in 0..200 {
            idle.push(TcpStream::connect(world.addrs[0]).await.unwrap());
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        for company in [0, 1] {
            let addr = world.addrs[company % world.addrs.len()];
            let start = Instant::now();
            let tried =
                tokio::time::timeout(Duration::from_secs(5), Client::open(addr, company)).await;
            let said = if tried.is_ok() {
                format!("{:.0} ms", start.elapsed().as_secs_f64() * 1e3)
            } else {
                "no answer in 5 s".into()
            };
            println!("  200 silent connections to company 0; company {company} connects: {said}");
        }
    });
    tokio.shutdown_timeout(Duration::from_secs(5));
}
