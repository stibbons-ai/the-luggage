use std::{
    process::Command,
    sync::Barrier,
    thread::{Scope, ScopedJoinHandle},
};

use super::super::support::tool_request;
use super::*;

const OPERATIONS: [&str; 4] = ["lexical", "hybrid", "status", "submit"];

fn delayed_ollama(listener: TcpListener) -> Peer {
    let router = Router::new().route("/api/tags", get(ollama_tags)).route(
        "/api/embed",
        post({
            let serial = Arc::new(tokio::sync::Mutex::new(()));
            move |Json(body): Json<Value>| async move {
                let _turn = serial.lock().await;
                tokio::time::sleep(Duration::from_millis(40)).await;
                let count = body["input"].as_array().unwrap().len();
                Json(json!({"embeddings":vec![vector(); count]}))
            }
        }),
    );
    Peer::serve(listener, router)
}

fn wave(server: &Server, i: usize, pending_job: &str) -> [(Duration, Value); 4] {
    let search = |mode| json!({"query":"baseline witness","mode":mode,"source":"witness"});
    let barrier = Barrier::new(4);
    thread::scope(|scope| {
        [
            ("luggage_search", search("lexical")),
            ("luggage_search", search("hybrid")),
            ("luggage_job", json!({"job_id":pending_job})),
            (
                "luggage_ingest",
                json!({"request_id":format!("probe-{i}"),
                "sources":[{"key":format!("probe-{i}"),"content":""}]}),
            ),
        ]
        .map(|(tool, args)| {
            let request = server
                .request(reqwest::Method::POST, "/mcp")
                .json(&tool_request(tool, args));
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                let start = Instant::now();
                let reply = request.send().unwrap().json::<Value>().unwrap();
                (start.elapsed(), reply)
            })
        })
        .map(|task| task.join().unwrap())
    })
}

fn check_wave(samples: &[(Duration, Value); 4]) -> String {
    let content = |index: usize| &samples[index].1["result"]["structuredContent"];
    for sample in &samples[..2] {
        let result = &sample.1["result"]["structuredContent"];
        assert_eq!(
            result["hits"][0]["excerpt"], "baseline witness",
            "{sample:?}"
        );
        assert!(result["degraded"].is_null());
    }
    assert_eq!(
        content(1)["hits"][0]["match_methods"],
        json!(["lexical", "semantic"])
    );
    assert!(matches!(
        content(2)["state"].as_str(),
        Some("accepted" | "succeeded")
    ));
    content(3)["job_id"]
        .as_str()
        .unwrap_or_else(|| panic!("{:?}", samples[3]))
        .into()
}

fn workflow_counts(db: &Connection) -> (i64, i64) {
    db.query_row(
        "SELECT count(*) FILTER (WHERE status='PENDING'), count(*) FILTER (WHERE status='ENQUEUED')
         FROM workflow_status WHERE queue_name='semantic'",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .unwrap()
}

fn wait_for_backlog(db: &Connection, queued: i64) {
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        let observed = workflow_counts(db);
        assert!(observed.0 <= 2, "native semantic claims: {observed:?}");
        if observed == (2, queued) {
            return;
        }
        assert!(
            Instant::now() < until,
            "expected (2, {queued}), observed {observed:?}"
        );
        thread::yield_now();
    }
}

fn rss_kib(pid: u32) -> u64 {
    let output = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output()
        .unwrap();
    String::from_utf8_lossy(&output.stdout)
        .trim()
        .parse()
        .unwrap()
}

fn sample_rss<'scope>(
    scope: &'scope Scope<'scope, '_>,
    pid: u32,
) -> (mpsc::Sender<()>, ScopedJoinHandle<'scope, u64>) {
    let (stop, finished) = mpsc::channel::<()>();
    let (started, ready) = mpsc::sync_channel(0);
    let sampler = scope.spawn(move || {
        let mut peak = rss_kib(pid);
        started.send(()).unwrap();
        while let Err(mpsc::RecvTimeoutError::Timeout) =
            finished.recv_timeout(Duration::from_millis(50))
        {
            peak = peak.max(rss_kib(pid));
        }
        peak.max(rss_kib(pid))
    });
    ready.recv().unwrap();
    (stop, sampler)
}

fn measure<T>(server: &Server, enabled: bool, load: impl FnOnce() -> T) -> (T, u64) {
    if !enabled {
        return (load(), 0);
    }
    thread::scope(|scope| {
        let (stop, sampler) = sample_rss(scope, server.child.id());
        let result = load();
        drop(stop);
        (result, sampler.join().unwrap())
    })
}

fn corpus_drained(path: &std::path::Path, started: Instant) -> Duration {
    let db = Connection::open(path).unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    let mut pending = db
        .prepare(
            "SELECT EXISTS(SELECT 1 FROM jobs j JOIN job_revisions jr ON jr.job_id=j.id
         JOIN revisions r ON r.id=jr.revision_id
         WHERE j.request_id GLOB 'load-*' AND (r.lexical<>'ready' OR r.semantic<>'ready'))",
        )
        .unwrap();
    loop {
        if !pending.query_row([], |row| row.get::<_, bool>(0)).unwrap() {
            return started.elapsed();
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "corpus did not drain"
        );
        // Sample durable state independently of the MCP probe waves.
        thread::park_timeout(Duration::from_millis(10));
    }
}

fn print_latency(samples: &mut [Vec<Duration>; 4]) {
    for (name, values) in OPERATIONS.into_iter().zip(samples) {
        values.sort_unstable();
        let percentile =
            |p: usize| values[(values.len() * p).div_ceil(100) - 1].as_secs_f64() * 1000.0;
        eprintln!(
            "{name} n={} ms p50={:.2} p95={:.2} p99={:.2} max={:.2}",
            values.len(),
            percentile(50),
            percentile(95),
            percentile(99),
            percentile(100)
        );
    }
}

fn backlog_load(job_count: usize, measured: bool) {
    let (fixture, ollama_sock, qdrant_sock) = local_pair();
    let _ollama = delayed_ollama(ollama_sock);
    let (entered, writes) = mpsc::channel();
    let peer = Arc::new(Points {
        writes: Some(entered),
        ..Points::default()
    });
    let _qdrant = qdrant(qdrant_sock, peer.clone());
    let mut server = fixture.start();
    let witness = submit(&server, "witness", &[("witness", "baseline witness")]);
    writes.recv_timeout(WAIT).unwrap().release.send(()).unwrap();
    succeeded(&server, &witness);
    let db = Connection::open(&fixture.vault).unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    let ((jobs, held), first_peak) = measure(&server, measured, || {
        let jobs = (0..job_count)
            .map(|i| {
                let text = format!("# First\n\nload witness {i}\n\n# Next\n\ncontinued {i}\n");
                submit(
                    &server,
                    &format!("load-{i}"),
                    &[(&format!("load-{i}"), &text)],
                )
            })
            .collect::<Vec<_>>();
        let held = [(); 2].map(|()| writes.recv_timeout(WAIT).unwrap());
        wait_for_backlog(&db, job_count as i64 - 2);
        assert_eq!(status(&server, &jobs[0])["state"], "accepted");
        (jobs, held)
    });

    server.child.kill().unwrap();
    assert!(!run::wait(&mut server.child, Duration::from_secs(3)).success());
    drop(held);
    thread::scope(|scope| {
        let mut rss = None;
        let server = Fixture::start_observed(&mut fixture.command(), |pid| {
            if measured {
                rss = Some(sample_rss(scope, pid));
            }
        });
        let held = [(); 2].map(|()| writes.recv_timeout(WAIT).unwrap());
        wait_for_backlog(&db, job_count as i64 - 2);
        let mut samples: [Vec<_>; 4] = std::array::from_fn(|_| Vec::new());
        let observe = |samples: &mut [Vec<Duration>; 4], i| {
            let observations = wave(&server, i, jobs.last().unwrap());
            for (values, (time, _)) in samples.iter_mut().zip(&observations) {
                values.push(*time);
            }
            check_wave(&observations)
        };
        let first = observe(&mut samples, 0);
        assert_eq!(status(&server, jobs.last().unwrap())["state"], "accepted");
        let (finish, probes) = thread::scope(|scope| {
            let (released, start) = mpsc::channel();
            let vault = &fixture.vault;
            let drain =
                measured.then(|| scope.spawn(move || corpus_drained(vault, start.recv().unwrap())));
            let release = scope.spawn(move || {
                if measured {
                    released.send(Instant::now()).unwrap();
                }
                let mut delivered = held
                    .into_iter()
                    .filter_map(|call| call.release.send(()).ok())
                    .count();
                while delivered < job_count {
                    let call = writes.recv_timeout(WAIT).unwrap();
                    delivered += usize::from(call.release.send(()).is_ok());
                }
            });
            let mut probes = vec![first];
            if measured {
                probes.extend((1..32).map(|i| observe(&mut samples, i)));
            }
            release.join().unwrap();
            (drain.map(|task| task.join().unwrap()), probes)
        });
        for job in jobs.iter().chain(&probes) {
            assert_eq!(terminal(&server, job)["state"], "succeeded");
        }
        let memories: usize = db
            .query_row("SELECT count(*) FROM memories", [], |row| row.get(0))
            .unwrap();
        assert_eq!(memories, 1 + job_count * 2);
        assert_eq!(peer.saved.lock().unwrap().len(), memories);
        if let Some((stop, sampler)) = rss.take() {
            drop(stop);
            let restart_peak = sampler.join().unwrap();
            let seconds = finish.unwrap().as_secs_f64();
            eprintln!(
                "backlog={job_count} initial_peak_rss_kib={first_peak} restarted_peak_rss_kib={restart_peak} release_to_corpus_ready_seconds={seconds:.3} jobs_per_second={:.2}",
                job_count as f64 / seconds
            );
            print_latency(&mut samples);
        }
        server.stop_and_logs();
    });
}

#[test]
fn useful_search_status_and_submission_overlap_a_native_backlog_and_restart() {
    backlog_load(12, false);
}

#[test]
#[ignore = "release diagnostics; use LUGGAGE_LOAD_JOBS and LUGGAGE_LOAD_SECTIONS"]
fn measure_server_ingestion_load() {
    if let Ok(jobs) = std::env::var("LUGGAGE_LOAD_JOBS") {
        backlog_load(jobs.parse().unwrap(), true);
    }
    if let Ok(sections) = std::env::var("LUGGAGE_LOAD_SECTIONS") {
        measure_markdown(sections.parse().unwrap());
    }
}

fn measure_markdown(sections: usize) {
    let (fixture, ollama_sock, qdrant_sock) = local_pair();
    let _ollama = delayed_ollama(ollama_sock);
    let (entered, writes) = mpsc::channel();
    let _qdrant = qdrant(
        qdrant_sock,
        Arc::new(Points {
            writes: Some(entered),
            ..Points::default()
        }),
    );
    let server = match std::env::var_os("LUGGAGE_LOAD_BINARY") {
        Some(binary) => Fixture::start_with(
            Command::new(binary)
                .args(["serve", "--config"])
                .arg(fixture.path().join("server.toml")),
        ),
        None => fixture.start(),
    };
    let witness = submit(&server, "witness", &[("witness", "baseline witness")]);
    writes.recv_timeout(WAIT).unwrap().release.send(()).unwrap();
    succeeded(&server, &witness);
    let mut markdown = "# A\n\nparagraph\n\n".repeat(sections);
    if sections >= 1_600_000 {
        // Every newline costs one extra byte in the JSON string. Stay below the wire cap.
        let spaces = (32 * 1024 * 1024 - 4096) - markdown.len() - 4 * sections;
        markdown.extend(std::iter::repeat_n(' ', spaces));
    }
    let original_bytes = markdown.len();
    let ((elapsed, mut samples, failures), peak) = measure(&server, true, || {
        let started = Instant::now();
        let job = submit(&server, "large-markdown", &[("large", &markdown)]);
        let mut samples: [Vec<_>; 4] = std::array::from_fn(|_| Vec::new());
        let mut failures = BTreeMap::<String, usize>::new();
        for i in 0.. {
            let observations = wave(&server, i, &job);
            for ((values, (time, reply)), name) in
                samples.iter_mut().zip(&observations).zip(OPERATIONS)
            {
                values.push(*time);
                if reply["result"]["isError"] == true || reply.get("error").is_some() {
                    let code = reply["result"]["structuredContent"]["error"]["code"]
                        .as_str()
                        .unwrap_or("unknown");
                    *failures.entry(format!("{name}:{code}")).or_default() += 1;
                }
            }
            let receipt = status(&server, &job);
            if receipt["lexical"] == "ready" {
                break;
            }
            assert_eq!(receipt["lexical"], "pending", "{receipt}");
            assert!(started.elapsed() < Duration::from_secs(480), "{receipt}");
        }
        (started.elapsed(), samples, failures)
    });
    let db = Connection::open(&fixture.vault).unwrap();
    let count: usize = db
        .query_row("SELECT count(*) FROM memories", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, sections + 1);
    eprintln!(
        "sections={sections} bytes={original_bytes} server_peak_rss_kib={peak} sections_per_second={:.2} errors={failures:?}",
        sections as f64 / elapsed.as_secs_f64()
    );
    print_latency(&mut samples);
    server.stop_and_logs();
}
