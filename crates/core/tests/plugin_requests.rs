//! The plugin host with a tool that hangs (issue #994): the other plugins' tools answer meanwhile,
//! the stuck call ends with a refusal at the run's deadline, and the journal names every call when
//! it starts, while it hangs and when it ends.

#![allow(missing_docs, clippy::unwrap_used)]

mod common;

use std::fs;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use common::packages::{config, head, settings, tool, write_package};
use common::{Scratch, client_request};
use paseka_contracts::generated::c12::RefusalCode;
use paseka_contracts::plugin_client::{ClientOp, ClientResponse};
use paseka_core::plugins::client;
use serde_json::json;

/// The most time a line or an answer that is due at once may take on a loaded runner.
const SOON: Duration = Duration::from_secs(20);

struct Daemon(Child);

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// `paseka-plugins serve` over `config` and the lines of its journal.
fn serve(config: &Path) -> (Daemon, Receiver<String>) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_paseka-plugins"))
        .args(["serve", "--config"])
        .arg(config)
        .stdin(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stderr = child.stderr.take().unwrap();
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            eprintln!("{line}");
            let _ = tx.send(line);
        }
    });
    (Daemon(child), rx)
}

/// The next line of `journal` that starts with `paseka-plugins: <what>`, within `limit`.
fn line(journal: &Receiver<String>, what: &str, limit: Duration) -> String {
    let until = Instant::now() + limit;
    let start = format!("paseka-plugins: {what}");
    loop {
        let left = until.saturating_duration_since(Instant::now());
        let line = journal
            .recv_timeout(left)
            .unwrap_or_else(|_| panic!("no line {start:?}"));
        if line.starts_with(&start) {
            return line;
        }
    }
}

fn call(socket: &Path, plugin: &str, tool: &str) -> ClientResponse {
    let mut asked = client_request(ClientOp::Call, Some(plugin));
    asked.tool = Some(tool.to_owned());
    asked.args = json!({"private": "words"}).as_object().cloned();
    client::send(socket, &asked).unwrap()
}

#[test]
fn a_tool_that_hangs_is_named_ends_with_a_refusal_and_holds_no_other_plugin() {
    let scratch = Scratch::new();
    let settings = settings(&scratch);
    for (name, its_tool) in [("stuck", "fake_hang"), ("fine", "fake_touch")] {
        let toml = head(name, "product") + &tool(its_tool, "read");
        write_package(&settings.dir, name, &toml);
    }
    let config = config(&scratch);
    let keys = fs::read_to_string(&config).unwrap();
    fs::write(&config, format!("{keys}listen = \"127.0.0.1:0\"\n")).unwrap();
    let (_daemon, journal) = serve(&config);
    line(&journal, "ready:", SOON);
    let socket = settings.socket;
    for name in ["stuck", "fine"] {
        let mut on = client_request(ClientOp::Toggle, Some(name));
        on.enabled = Some(true);
        assert!(client::send(&socket, &on).unwrap().ok);
    }

    let asked = Instant::now();
    let stuck = {
        let socket = socket.clone();
        thread::spawn(move || call(&socket, "stuck", "fake_hang"))
    };
    line(&journal, "fake_hang started", SOON);
    let fine = call(&socket, "fine", "fake_touch");
    assert!(fine.ok, "{fine:?}");
    assert!(!stuck.is_finished(), "the stuck call hangs meanwhile");
    line(&journal, "fake_touch started", SOON);
    let ended = line(&journal, "fake_touch ok in ", SOON);
    assert!(ended.ends_with(" s"), "{ended}");
    line(&journal, "fake_hang still runs after 5 s", SOON);

    let refusal = stuck.join().unwrap().refusal.unwrap();
    let took = asked.elapsed();
    assert_eq!(refusal.code, RefusalCode::Timeout, "{refusal:?}");
    assert!(refusal.message.contains("deadline"), "{refusal:?}");
    assert!(took < Duration::from_secs(30) + SOON, "{took:?}");
    let ended = line(&journal, "fake_hang timeout in ", SOON);
    assert!(!ended.contains("words"), "{ended}");
    // The lock of the stuck run is free again.
    assert!(
        client::send(&socket, &client_request(ClientOp::Plugins, None))
            .unwrap()
            .ok
    );
}
