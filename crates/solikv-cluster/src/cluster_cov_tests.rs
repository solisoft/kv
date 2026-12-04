//! State-machine tests of `ClusterManager`: `CLUSTER` subcommands, bus
//! messages, the cron (pings, failure detection, elections, replica
//! migration) and the saved configuration. In process, with a recording
//! `ClusterHost` and no bus, so they are fast and deterministic.

use super::*;
use std::sync::atomic::AtomicU64;

/// A `ClusterHost` that records what the cluster asked of it.
#[derive(Default)]
struct Host {
    offset: AtomicU64,
    dbsize: AtomicU64,
    slot_keys: Mutex<HashMap<u16, Vec<Bytes>>>,
    log: Mutex<Vec<String>>,
}

impl ClusterHost for Host {
    fn repl_offset(&self) -> u64 {
        self.offset.load(Ordering::Relaxed)
    }
    fn replicate(&self, ip: &str, port: u16) {
        self.log.lock().push(format!("replicate {ip}:{port}"));
    }
    fn promote(&self) {
        self.log.lock().push("promote".into());
    }
    fn pause_writes(&self, ms: u64) {
        self.log.lock().push(format!("pause {ms}"));
    }
    fn deliver_publish(&self, channel: &[u8], message: &[u8], shard: bool) {
        self.log.lock().push(format!(
            "publish {} {} {}",
            String::from_utf8_lossy(channel),
            String::from_utf8_lossy(message),
            shard
        ));
    }
    fn dbsize(&self) -> u64 {
        self.dbsize.load(Ordering::Relaxed)
    }
    fn count_keys_in_slot(&self, slot: u16) -> u64 {
        self.slot_keys
            .lock()
            .get(&slot)
            .map_or(0, |k| k.len() as u64)
    }
    fn keys_in_slot(&self, slot: u16, count: usize) -> Vec<Bytes> {
        self.slot_keys
            .lock()
            .get(&slot)
            .map(|k| k.iter().take(count).cloned().collect())
            .unwrap_or_default()
    }
}

impl Host {
    fn log(&self) -> Vec<String> {
        self.log.lock().clone()
    }
}

fn mgr_at(port: u16) -> ClusterManager {
    ClusterManager::new(
        "127.0.0.1".into(),
        port,
        port + 10000,
        ClusterConfig::default(),
    )
}

fn mgr() -> ClusterManager {
    mgr_at(7000)
}

fn with_host(m: &ClusterManager) -> Arc<Host> {
    let h = Arc::new(Host::default());
    let _ = m.host.set(h.clone());
    h
}

fn nid(c: char) -> String {
    c.to_string().repeat(40)
}

fn add_node(m: &ClusterManager, id: &str, port: u16, master: Option<&str>, epoch: u64) {
    let mut st = m.state.lock();
    let mut n = Node::new(id.into(), "127.0.0.1".into(), port, port + 10000);
    n.master = master.map(Into::into);
    n.config_epoch = epoch;
    st.nodes.insert(id.into(), n);
    m.refresh(&mut st);
}

fn own(m: &ClusterManager, lo: usize, hi: usize, id: &str) {
    let mut st = m.state.lock();
    for s in lo..=hi {
        st.owners[s] = Some(id.to_string());
    }
    m.refresh(&mut st);
}

fn set_master_of_me(m: &ClusterManager, master: Option<&str>) {
    let mut st = m.state.lock();
    let me = st.myself.clone();
    st.nodes.get_mut(&me).unwrap().master = master.map(Into::into);
    m.refresh(&mut st);
}

fn node<R>(m: &ClusterManager, id: &str, f: impl FnOnce(&mut Node) -> R) -> R {
    let mut st = m.state.lock();
    f(st.nodes.get_mut(id).unwrap())
}

/// Run `f` under the lock with fresh effects; the effects come back
/// unexecuted, for inspection.
fn locked<R>(m: &ClusterManager, f: impl FnOnce(&mut State, &mut Effects) -> R) -> (R, Effects) {
    let mut st = m.state.lock();
    let mut fx = Effects::default();
    let r = f(&mut st, &mut fx);
    (r, fx)
}

fn kinds(fx: &Effects) -> Vec<(String, &'static str)> {
    let mut v: Vec<_> = fx
        .sends
        .iter()
        .map(|(id, _, _, m)| (id.clone(), m.kind()))
        .collect();
    v.sort();
    v
}

fn c(m: &ClusterManager, args: &[&str]) -> CommandResponse {
    m.command(
        &args
            .iter()
            .map(|a| Bytes::from(a.to_string()))
            .collect::<Vec<_>>(),
    )
}

fn err(r: CommandResponse) -> String {
    match r {
        CommandResponse::Error(e) => e,
        other => panic!("expected an error, got {other:?}"),
    }
}

fn ok(r: CommandResponse) {
    assert!(matches!(r, CommandResponse::Ok), "expected OK, got {r:?}");
}

fn bulk(r: &CommandResponse) -> String {
    match r {
        CommandResponse::BulkString(b) | CommandResponse::SimpleString(b) => {
            String::from_utf8_lossy(b).into_owned()
        }
        other => panic!("expected a string, got {other:?}"),
    }
}

fn arr(r: CommandResponse) -> Vec<CommandResponse> {
    match r {
        CommandResponse::Array(a) => a,
        other => panic!("expected an array, got {other:?}"),
    }
}

fn map_get<'a>(r: &'a CommandResponse, key: &str) -> &'a CommandResponse {
    let CommandResponse::Map(kv) = r else {
        panic!("expected a map, got {r:?}")
    };
    &kv.iter().find(|(k, _)| bulk(k) == key).unwrap().1
}

fn hdr(id: &str, port: u16, master: Option<&str>, epoch: u64, slots: Vec<(u16, u16)>) -> Header {
    Header {
        id: id.into(),
        ip: "127.0.0.1".into(),
        port,
        cport: port + 10000,
        hostname: String::new(),
        master: master.map(Into::into),
        current_epoch: 0,
        config_epoch: epoch,
        offset: 0,
        slots,
        paused: false,
        state_ok: true,
    }
}

fn ping(h: Header) -> Message {
    Message::Ping {
        h,
        ping_id: String::new(),
        gossip: vec![],
    }
}

fn pong(h: Header) -> Message {
    Message::Pong {
        h,
        ping_id: String::new(),
        gossip: vec![],
    }
}

fn seen(id: &str, port: u16, pfail: bool, fail: bool) -> Seen {
    Seen {
        id: id.into(),
        ip: "127.0.0.1".into(),
        port,
        cport: port + 10000,
        pfail,
        fail,
    }
}

fn tmp_dir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("solikv-cov-{tag}-{}", generate_node_id()));
    std::fs::create_dir_all(&d).unwrap();
    d
}

// ---------------------------------------------------------------------------
// Accessors and simple subcommands
// ---------------------------------------------------------------------------

#[test]
fn accessors_route_keys_by_slot_ownership() {
    let m = mgr();
    assert!(m.is_enabled());
    assert_eq!(m.node_timeout(), 15_000);
    assert_eq!(m.key_slot(b"foo"), 12182, "Redis' CLUSTER KEYSLOT foo");
    assert_eq!(m.route(b"foo"), Route::Remote(12182));
    assert!(!m.is_my_slot(b"foo"));
    m.add_slots(&[12182]).unwrap();
    assert_eq!(m.route(b"foo"), Route::Local);
    assert!(m.is_my_slot(b"{foo}bar"), "the hash tag decides the slot");
    assert_eq!(
        m.masters(),
        vec![(m.node_id(), "127.0.0.1".to_string(), 7000)]
    );
    assert_eq!(m.my_master_addr(), None);
    assert_eq!(bulk(&c(&m, &["MYSHARDID"])), m.node_id());
    assert_eq!(bulk(&c(&m, &["MYID"])), m.node_id());
    assert!(matches!(
        c(&m, &["KEYSLOT", "foo"]),
        CommandResponse::Integer(12182)
    ));
    assert!(arr(c(&m, &["LINKS"])).is_empty(), "no bus, no links");
    let help = arr(c(&m, &["help"]));
    assert!(bulk(&help[0]).starts_with("CLUSTER <subcommand>"));
    assert!(help.iter().any(|l| bulk(l) == "FORGET <node-id>"));
}

#[test]
fn argument_errors_match_redis() {
    let m = mgr();
    let arity = |c: &str| format!("ERR wrong number of arguments for '{c}' command");
    let cases: Vec<(Vec<&str>, String)> = vec![
        (vec!["KEYSLOT"], arity("cluster|keyslot")),
        (vec!["MEET", "127.0.0.1"], arity("cluster|meet")),
        (vec!["MEET", "a", "b", "c", "d"], arity("cluster|meet")),
        (
            vec!["MEET", "127.0.0.1", "x"],
            "ERR Invalid base port specified: x".into(),
        ),
        (
            vec!["MEET", "127.0.0.1", "7001", "x"],
            "ERR Invalid bus port specified".into(),
        ),
        (
            vec!["MEET", "127.0.0.1", "60000"],
            "ERR Invalid base port specified".into(),
        ),
        (vec!["ADDSLOTS"], arity("cluster|addslots")),
        (vec!["ADDSLOTSRANGE", "1"], arity("cluster|addslotsrange")),
        (vec!["DELSLOTS"], arity("cluster|delslots")),
        (
            vec!["ADDSLOTSRANGE", "x", "2"],
            "ERR Invalid or out of range slot".into(),
        ),
        (
            vec!["ADDSLOTSRANGE", "9", "8"],
            "ERR start slot number 9 is greater than end slot number 8".into(),
        ),
        (
            vec!["ADDSLOTS", "5-2"],
            "ERR Invalid or out of range slot".into(),
        ),
        (
            vec!["ADDSLOTS", "x-2"],
            "ERR Invalid or out of range slot".into(),
        ),
        (
            vec!["ADDSLOTS", "1-16384"],
            "ERR Invalid or out of range slot".into(),
        ),
        (
            vec!["ADDSLOTS", "abc"],
            "ERR Invalid or out of range slot".into(),
        ),
        (vec!["COUNTKEYSINSLOT"], arity("cluster|countkeysinslot")),
        (vec!["COUNTKEYSINSLOT", "16384"], "ERR Invalid slot".into()),
        (vec!["GETKEYSINSLOT", "1"], arity("cluster|getkeysinslot")),
        (vec!["GETKEYSINSLOT", "x", "1"], "ERR Invalid slot".into()),
        (
            vec!["GETKEYSINSLOT", "1", "x"],
            "ERR Invalid number of keys".into(),
        ),
        (
            vec!["GETKEYSINSLOT", "1", "-1"],
            "ERR Invalid number of keys".into(),
        ),
        (
            vec!["COUNT-FAILURE-REPORTS"],
            arity("cluster|count-failure-reports"),
        ),
        (
            vec!["COUNT-FAILURE-REPORTS", "zz"],
            "ERR Unknown node zz".into(),
        ),
        (vec!["FORGET"], arity("cluster|forget")),
        (vec!["FORGET", "zz"], "ERR Unknown node zz".into()),
        (vec!["REPLICATE"], arity("cluster|replicate")),
        (vec!["REPLICATE", "zz"], "ERR Unknown node zz".into()),
        (vec!["REPLICAS"], arity("cluster|replicas")),
        (vec!["SLAVES", "zz"], "ERR Unknown node zz".into()),
        (vec!["FAILOVER", "FORCE", "x"], "ERR syntax error".into()),
        (vec!["RESET", "MEDIUM"], "ERR syntax error".into()),
        (vec!["SET-CONFIG-EPOCH"], arity("cluster|set-config-epoch")),
        (
            vec!["SET-CONFIG-EPOCH", "x"],
            "ERR Invalid config epoch specified".into(),
        ),
        (vec!["SETSLOT", "1"], arity("cluster|setslot")),
        (
            vec!["SETSLOT", "16384", "STABLE"],
            "ERR Invalid or out of range slot".into(),
        ),
        (
            vec!["SETSLOT", "1", "BOGUS"],
            "ERR Invalid CLUSTER SETSLOT action or number of arguments. Try CLUSTER HELP".into(),
        ),
        (vec!["SETSLOT", "1", "MIGRATING"], "ERR syntax error".into()),
        (vec!["SETSLOT", "1", "IMPORTING"], "ERR syntax error".into()),
        (vec!["SETSLOT", "1", "NODE"], "ERR syntax error".into()),
        (
            vec!["Bogus"],
            "ERR unknown subcommand 'Bogus'. Try CLUSTER HELP.".into(),
        ),
    ];
    for (args, want) in cases {
        assert_eq!(err(c(&m, &args)), want, "CLUSTER {args:?}");
    }
    assert_eq!(err(m.command(&[])), arity("cluster"));
    assert!(m.my_slot_ranges().is_empty(), "no error changed anything");
}

#[test]
fn meet_files_a_handshake_node_once() {
    let m = mgr();
    ok(c(&m, &["MEET", "127.0.0.1", "7001"]));
    ok(c(&m, &["MEET", "127.0.0.1", "7001"]));
    ok(c(&m, &["MEET", "127.0.0.1", "7000"])); // myself
    ok(c(&m, &["MEET", "127.0.0.1", "7002", "17555"]));
    let st = m.state.lock();
    let mut hs: Vec<(u16, u16)> = st
        .nodes
        .values()
        .filter(|n| n.handshake)
        .map(|n| (n.port, n.cport))
        .collect();
    hs.sort();
    assert_eq!(hs, vec![(7001, 17001), (7002, 17555)]);
    drop(st);
    assert!(m.info().contains("cluster_known_nodes:1\r\n"));
    assert_eq!(m.masters().len(), 1, "a node in handshake is no master yet");
    assert_eq!(m.nodes_text().matches("handshake").count(), 2);
}

#[test]
fn slot_ranges_add_and_delete() {
    let m = mgr();
    ok(c(&m, &["ADDSLOTS", "1-3", "7"]));
    assert_eq!(m.my_slot_ranges(), vec![(1, 3), (7, 7)]);
    ok(c(&m, &["DELSLOTSRANGE", "1", "2"]));
    assert_eq!(m.my_slot_ranges(), vec![(3, 3), (7, 7)]);
    assert_eq!(
        err(c(&m, &["DELSLOTS", "7", "7"])),
        "ERR Slot 7 specified multiple times"
    );
    assert_eq!(
        err(c(&m, &["DELSLOTS", "9"])),
        "ERR Slot 9 is already unassigned"
    );
    ok(c(&m, &["DELSLOTS", "7"]));
    assert_eq!(m.my_slot_ranges(), vec![(3, 3)]);
}

#[test]
fn deleting_a_migrating_slot_ends_the_migration() {
    let m = mgr();
    let b = nid('b');
    add_node(&m, &b, 7001, None, 1);
    m.add_slots(&[10]).unwrap();
    ok(c(&m, &["SETSLOT", "10", "MIGRATING", &b]));
    assert_eq!(m.migrating_to(10), Some(("127.0.0.1".into(), 7001)));
    m.del_slots(&[10]).unwrap();
    assert_eq!(m.migrating_to(10), None);
    assert!(!m.nodes_text().contains("->-"));
}

#[test]
fn flushslots_needs_an_empty_db_and_keeps_others_slots() {
    let m = mgr();
    let host = with_host(&m);
    let b = nid('b');
    add_node(&m, &b, 7001, None, 1);
    m.add_slots(&[1, 2, 3]).unwrap();
    own(&m, 100, 100, &b);
    host.dbsize.store(3, Ordering::Relaxed);
    assert_eq!(
        err(c(&m, &["FLUSHSLOTS"])),
        "ERR DB must be empty to perform CLUSTER FLUSHSLOTS."
    );
    assert_eq!(m.my_slot_ranges(), vec![(1, 3)]);
    host.dbsize.store(0, Ordering::Relaxed);
    ok(c(&m, &["FLUSHSLOTS"]));
    assert!(m.my_slot_ranges().is_empty());
    assert_eq!(m.slot_owner(100), Some(b));
}

#[test]
fn keys_in_slot_come_from_the_host() {
    let m = mgr();
    // Without a host: nothing.
    assert!(matches!(
        c(&m, &["COUNTKEYSINSLOT", "5"]),
        CommandResponse::Integer(0)
    ));
    assert!(arr(c(&m, &["GETKEYSINSLOT", "5", "3"])).is_empty());
    let host = with_host(&m);
    host.slot_keys.lock().insert(
        5,
        vec![Bytes::from("k1"), Bytes::from("k2"), Bytes::from("k3")],
    );
    assert!(matches!(
        c(&m, &["COUNTKEYSINSLOT", "5"]),
        CommandResponse::Integer(3)
    ));
    let keys: Vec<String> = arr(c(&m, &["GETKEYSINSLOT", "5", "2"]))
        .iter()
        .map(bulk)
        .collect();
    assert_eq!(keys, vec!["k1", "k2"]);
    assert!(arr(c(&m, &["GETKEYSINSLOT", "6", "10"])).is_empty());
}

// ---------------------------------------------------------------------------
// FORGET, REPLICATE, FAILOVER, RESET, epochs
// ---------------------------------------------------------------------------

#[test]
fn forget_removes_a_node_and_keeps_it_out_for_a_while() {
    let m = mgr();
    let (b, cc, d, e) = (nid('b'), nid('c'), nid('d'), nid('e'));
    add_node(&m, &b, 7001, None, 1);
    add_node(&m, &cc, 7002, None, 1);
    own(&m, 0, 9, &b);
    assert_eq!(
        err(c(&m, &["FORGET", &m.node_id()])),
        "ERR I tried hard but I can't forget myself..."
    );
    ok(c(&m, &["FORGET", &b]));
    assert!(!m.state.lock().nodes.contains_key(&b));
    assert_eq!(m.slot_owner(5), None, "its slots are unassigned");
    // It talks again: ignored while blacklisted.
    m.handle(ping(hdr(&b, 7001, None, 1, vec![])));
    assert!(!m.state.lock().nodes.contains_key(&b));
    // Gossip about it, about a failed stranger, about myself: ignored; about
    // a healthy stranger: met.
    m.handle(Message::Ping {
        h: hdr(&cc, 7002, None, 1, vec![]),
        ping_id: String::new(),
        gossip: vec![
            seen(&b, 7001, false, false),
            seen(&d, 7003, false, true),
            seen(&m.node_id(), 7000, true, false),
            seen(&e, 7004, false, false),
        ],
    });
    let st = m.state.lock();
    assert!(!st.nodes.contains_key(&b));
    assert!(!st.nodes.contains_key(&d));
    assert!(st.nodes.contains_key(&e));
    assert!(
        !st.nodes[&st.myself].pfail,
        "gossip about myself is ignored"
    );
}

#[test]
fn a_replica_cannot_forget_its_master() {
    let m = mgr();
    let b = nid('b');
    add_node(&m, &b, 7001, None, 1);
    set_master_of_me(&m, Some(&b));
    assert_eq!(err(c(&m, &["FORGET", &b])), "ERR Can't forget my master!");
}

#[test]
fn replicate_checks_then_follows_the_master() {
    let m = mgr();
    let host = with_host(&m);
    let (b, r) = (nid('b'), nid('9'));
    add_node(&m, &b, 7001, None, 2);
    add_node(&m, &r, 7009, Some(&b), 0);
    own(&m, 0, 100, &b);
    assert_eq!(
        err(c(&m, &["REPLICATE", &m.node_id()])),
        "ERR Can't replicate myself"
    );
    assert_eq!(
        err(c(&m, &["REPLICATE", &r])),
        "ERR I can only replicate a master, not a replica."
    );
    m.add_slots(&[500]).unwrap();
    let busy = "ERR To set a master the node must be empty and without assigned slots.";
    assert_eq!(err(c(&m, &["REPLICATE", &b])), busy);
    m.del_slots(&[500]).unwrap();
    host.dbsize.store(1, Ordering::Relaxed);
    assert_eq!(err(c(&m, &["REPLICATE", &b])), busy);
    host.dbsize.store(0, Ordering::Relaxed);

    ok(c(&m, &["REPLICATE", &b]));
    assert!(m.is_replica());
    assert_eq!(host.log(), vec!["replicate 127.0.0.1:7001"]);
    assert_eq!(m.my_master_addr(), Some(("127.0.0.1".into(), 7001)));
    assert_eq!(
        bulk(&c(&m, &["MYSHARDID"])),
        b,
        "a replica's shard is its master's"
    );
    assert!(m.master_serves(50));
    assert!(!m.master_serves(200));
    assert!(!m.masters().iter().any(|(id, _, _)| *id == m.node_id()));
    let lines: Vec<String> = arr(c(&m, &["REPLICAS", &b])).iter().map(bulk).collect();
    assert_eq!(lines.len(), 2);
    let mine = lines.iter().find(|l| l.starts_with(&m.node_id())).unwrap();
    assert!(mine.contains(" myself,slave "), "{mine}");
    assert!(mine.contains(&format!(" {b} ")), "{mine}");
    assert!(
        m.info().contains("cluster_my_epoch:2\r\n"),
        "the master's epoch"
    );
    // A replica assigns no slots.
    let only_masters = "ERR Please use SETSLOT only with masters.";
    assert_eq!(m.add_slots(&[1]).unwrap_err(), only_masters);
    assert_eq!(err(c(&m, &["SETSLOT", "1", "STABLE"])), only_masters);
}

#[test]
fn failover_modes() {
    let m = mgr();
    let host = with_host(&m);
    let b = nid('b');
    assert_eq!(
        err(c(&m, &["FAILOVER"])),
        "ERR You should send CLUSTER FAILOVER to a replica"
    );
    add_node(&m, &b, 7001, None, 2);
    own(&m, 0, 99, &b);
    set_master_of_me(&m, Some(&b));
    m.state.lock().current_epoch = 2;
    assert_eq!(err(c(&m, &["FAILOVER", "SOFTLY"])), "ERR syntax error");

    // Default: asks the master to pause; not ready until caught up.
    ok(c(&m, &["FAILOVER"]));
    {
        let st = m.state.lock();
        let manual = st.election.manual.as_ref().unwrap();
        assert!(!manual.ready);
        assert_eq!(manual.master_offset, None);
    }
    // FORCE: ready at once.
    ok(c(&m, &["failover", "force"]));
    assert!(m.state.lock().election.manual.as_ref().unwrap().ready);

    // A failed master refuses the default mode.
    node(&m, &b, |n| n.fail = true);
    assert_eq!(
        err(c(&m, &["FAILOVER"])),
        "ERR Master is down or failed, please use CLUSTER FAILOVER FORCE"
    );

    // TAKEOVER: no vote, a new epoch, the slots.
    ok(c(&m, &["FAILOVER", "TAKEOVER"]));
    assert!(!m.is_replica());
    assert_eq!(m.slot_owner(0), Some(m.node_id()));
    assert_eq!(m.my_slot_ranges(), vec![(0, 99)]);
    let st = m.state.lock();
    assert_eq!(st.current_epoch, 3);
    assert_eq!(st.nodes[&st.myself].config_epoch, 3);
    assert!(st.election.manual.is_none());
    drop(st);
    assert_eq!(host.log(), vec!["promote"]);
}

#[test]
fn reset_soft_and_hard() {
    let m = mgr();
    let host = with_host(&m);
    let b = nid('b');
    add_node(&m, &b, 7001, None, 1);
    m.add_slots(&[0, 1, 2]).unwrap();
    m.state.lock().current_epoch = 4;
    host.dbsize.store(1, Ordering::Relaxed);
    assert_eq!(
        err(c(&m, &["RESET"])),
        "ERR CLUSTER RESET can't be called with master nodes containing keys"
    );
    host.dbsize.store(0, Ordering::Relaxed);
    let id = m.node_id();
    ok(c(&m, &["RESET", "soft"]));
    assert_eq!(m.node_id(), id, "a soft reset keeps the id");
    assert!(m.my_slot_ranges().is_empty());
    assert_eq!(m.state.lock().nodes.len(), 1);
    assert_eq!(m.state.lock().current_epoch, 4);
    // The forgotten nodes stay out for a minute.
    m.handle(ping(hdr(&b, 7001, None, 1, vec![])));
    assert_eq!(m.state.lock().nodes.len(), 1);

    ok(c(&m, &["RESET", "HARD"]));
    let new_id = m.node_id();
    assert_ne!(new_id, id, "a hard reset takes a new id");
    assert_eq!(new_id.len(), 40);
    assert!(m.nodes_text().starts_with(&new_id));
    let st = m.state.lock();
    assert_eq!((st.current_epoch, st.last_vote_epoch), (0, 0));
    drop(st);
    assert!(host.log().is_empty(), "a master has nothing to promote");

    // A replica's reset makes it a master again.
    add_node(&m, &b, 7001, None, 1);
    own(&m, 0, 10, &b);
    ok(c(&m, &["REPLICATE", &b]));
    host.dbsize.store(5, Ordering::Relaxed); // a replica's keys are its master's
    ok(c(&m, &["RESET"]));
    assert!(!m.is_replica());
    assert_eq!(host.log().last().unwrap(), "promote");
}

#[test]
fn bumpepoch_and_set_config_epoch() {
    let m = mgr();
    assert_eq!(bulk(&c(&m, &["BUMPEPOCH"])), "BUMPED 1");
    assert_eq!(bulk(&c(&m, &["BUMPEPOCH"])), "STILL 1");
    assert_eq!(
        err(c(&m, &["SET-CONFIG-EPOCH", "5"])),
        "ERR Node config epoch is already non-zero"
    );
    m.state.lock().current_epoch = 9;
    assert_eq!(bulk(&c(&m, &["BUMPEPOCH"])), "BUMPED 10");

    let fresh = mgr();
    ok(c(&fresh, &["SET-CONFIG-EPOCH", "5"]));
    {
        let st = fresh.state.lock();
        assert_eq!(st.current_epoch, 5);
        assert_eq!(st.nodes[&st.myself].config_epoch, 5);
    }
    assert!(fresh.info().contains("cluster_my_epoch:5\r\n"));
    let other = mgr();
    add_node(&other, &nid('b'), 7001, None, 0);
    assert_eq!(
        err(c(&other, &["SET-CONFIG-EPOCH", "1"])),
        "ERR The user can assign a config epoch only when the node does not know any other node."
    );
}

// ---------------------------------------------------------------------------
// SETSLOT
// ---------------------------------------------------------------------------

#[test]
fn setslot_migrating_importing_stable_node() {
    let m = mgr();
    let host = with_host(&m);
    let (b, r) = (nid('b'), nid('9'));
    add_node(&m, &b, 7001, None, 1);
    add_node(&m, &r, 7009, Some(&b), 0);
    own(&m, 2, 2, &b);

    assert_eq!(
        err(c(&m, &["SETSLOT", "1", "MIGRATING", &b])),
        "ERR I'm not the owner of hash slot 1"
    );
    m.add_slots(&[1]).unwrap();
    assert_eq!(
        err(c(&m, &["SETSLOT", "1", "MIGRATING", "zz"])),
        "ERR I don't know about node zz"
    );
    assert_eq!(
        err(c(&m, &["SETSLOT", "1", "MIGRATING", &r])),
        "ERR Target node is not a master"
    );
    ok(c(&m, &["SETSLOT", "1", "migrating", &b]));
    assert_eq!(m.migrating_to(1), Some(("127.0.0.1".into(), 7001)));
    assert!(m
        .nodes_text()
        .lines()
        .find(|l| l.starts_with(&m.node_id()))
        .unwrap()
        .ends_with(&format!(" 1 [1->-{b}]")));

    assert_eq!(
        err(c(&m, &["SETSLOT", "1", "IMPORTING", &b])),
        "ERR I'm already the owner of hash slot 1"
    );
    assert_eq!(
        err(c(&m, &["SETSLOT", "2", "IMPORTING", "zz"])),
        "ERR I don't know about node zz"
    );
    assert_eq!(
        err(c(&m, &["SETSLOT", "2", "IMPORTING", &r])),
        "ERR Target node is not a master"
    );
    ok(c(&m, &["SETSLOT", "2", "IMPORTING", &b]));
    assert!(m.is_importing(2));
    assert!(m.nodes_text().contains(&format!("[2-<-{b}]")));

    ok(c(&m, &["SETSLOT", "2", "STABLE"]));
    assert!(!m.is_importing(2));
    assert_eq!(m.slot_owner(2), Some(b.clone()), "STABLE changes no owner");

    assert_eq!(
        err(c(&m, &["SETSLOT", "1", "NODE", "zz"])),
        "ERR Unknown node zz"
    );
    assert_eq!(
        err(c(&m, &["SETSLOT", "1", "NODE", &r])),
        "ERR Target node is not a master"
    );
    host.slot_keys.lock().insert(1, vec![Bytes::from("k")]);
    assert_eq!(
        err(c(&m, &["SETSLOT", "1", "NODE", &b])),
        "ERR Can't assign hashslot 1 to a different node while I still hold keys for this hash slot."
    );
    host.slot_keys.lock().clear();
    ok(c(&m, &["SETSLOT", "1", "NODE", &b]));
    assert_eq!(m.slot_owner(1), Some(b));
    assert_eq!(
        m.migrating_to(1),
        None,
        "giving the slot away ends the migration"
    );
}

// ---------------------------------------------------------------------------
// Introspection output
// ---------------------------------------------------------------------------

#[test]
fn nodes_lines_carry_flags_hostnames_and_replica_epochs() {
    let m = mgr();
    let (b, cc, e) = (nid('b'), nid('c'), nid('e'));
    add_node(&m, &b, 7001, None, 4);
    add_node(&m, &cc, 7002, None, 1);
    add_node(&m, &e, 7004, Some(&b), 0);
    node(&m, &b, |n| {
        n.hostname = "bee".into();
        n.pfail = true;
    });
    node(&m, &cc, |n| {
        n.fail = true;
        n.pong_recv = 1;
    });
    node(&m, &e, |n| n.pong_recv = 1);
    m.add_slots(&[5]).unwrap();
    own(&m, 6, 8, &b);
    let text = m.nodes_text();
    let line = |id: &str| -> Vec<String> {
        text.lines()
            .find(|l| l.starts_with(id))
            .unwrap()
            .split(' ')
            .map(String::from)
            .collect()
    };
    let lb = line(&b);
    assert_eq!(lb[1], "127.0.0.1:7001@17001,bee");
    assert_eq!(lb[2], "master,fail?");
    assert_eq!(lb[6], "4");
    assert_eq!(lb[7], "disconnected");
    assert_eq!(lb[8], "6-8");
    let lc = line(&cc);
    assert_eq!(lc[2], "master,fail");
    assert_eq!(lc[7], "disconnected");
    let le = line(&e);
    assert_eq!(le[2], "slave");
    assert_eq!(le[3], b);
    assert_eq!(le[6], "4", "a replica shows its master's epoch");
    assert_eq!(le[7], "connected");
    let me = line(&m.node_id());
    assert_eq!(me[2], "myself,master");
    assert_eq!(me[8], "5", "a single slot is not a range");
}

#[test]
fn info_counts_slots_by_owner_health() {
    let m = mgr();
    let (b, cc) = (nid('b'), nid('c'));
    add_node(&m, &b, 7001, None, 1);
    add_node(&m, &cc, 7002, None, 2);
    own(&m, 0, 8191, &m.node_id());
    own(&m, 8192, 12287, &b);
    own(&m, 12288, 16383, &cc);
    assert!(m.is_up());
    node(&m, &b, |n| n.pfail = true);
    node(&m, &cc, |n| n.fail = true);
    own(&m, 0, 0, &m.node_id()); // refresh
    assert!(!m.is_up(), "a failed owner takes the cluster down");
    let info = m.info();
    for want in [
        "cluster_state:fail",
        "cluster_slots_assigned:16384",
        "cluster_slots_ok:8192",
        "cluster_slots_pfail:4096",
        "cluster_slots_fail:4096",
        "cluster_known_nodes:3",
        "cluster_size:3",
        "cluster_stats_messages_sent:0",
    ] {
        assert!(info.contains(&format!("{want}\r\n")), "{want} in {info}");
    }
}

#[test]
fn a_master_cut_off_from_the_majority_stops_serving() {
    let cfg = ClusterConfig {
        require_full_coverage: false,
        ..Default::default()
    };
    let m = ClusterManager::new("127.0.0.1".into(), 7000, 17000, cfg);
    assert!(
        m.is_up(),
        "no full coverage required: up while serving nothing"
    );
    let (b, cc) = (nid('b'), nid('c'));
    add_node(&m, &b, 7001, None, 1);
    add_node(&m, &cc, 7002, None, 2);
    own(&m, 0, 9, &m.node_id());
    own(&m, 10, 19, &b);
    own(&m, 20, 29, &cc);
    assert!(m.is_up());
    node(&m, &b, |n| n.pfail = true);
    own(&m, 0, 0, &m.node_id());
    assert!(m.is_up(), "two of three reachable is a majority");
    node(&m, &cc, |n| n.fail = true);
    own(&m, 0, 0, &m.node_id());
    assert!(!m.is_up(), "one of three is a minority");
    assert_eq!(m.slot_route(0), SlotRoute::Down);
}

#[test]
fn slots_and_shards_replies() {
    let m = mgr();
    let (b, e, f) = (nid('b'), nid('e'), nid('f'));
    add_node(&m, &b, 7001, None, 1);
    add_node(&m, &e, 7004, Some(&b), 0);
    add_node(&m, &f, 7005, Some(&b), 0);
    node(&m, &f, |n| n.fail = true);
    own(&m, 0, 9, "ghost-node-not-in-the-table");
    own(&m, 100, 200, &b);

    let rows = arr(m.slots_reply());
    assert_eq!(rows.len(), 1, "a range of an unknown owner is left out");
    let row = arr(rows[0].clone());
    assert!(matches!(row[0], CommandResponse::Integer(100)));
    assert!(matches!(row[1], CommandResponse::Integer(200)));
    assert_eq!(row.len(), 4, "the master and its one healthy replica");
    let replica = arr(row[3].clone());
    assert_eq!(bulk(&replica[2]), e);

    let shards = arr(c(&m, &["SHARDS"]));
    assert_eq!(shards.len(), 2, "me and b");
    let shard_b = shards
        .iter()
        .find(|s| {
            let nodes = arr(map_get(s, "nodes").clone());
            bulk(map_get(&nodes[0], "id")) == b
        })
        .unwrap();
    let slots = arr(map_get(shard_b, "slots").clone());
    assert!(matches!(
        slots[..],
        [CommandResponse::Integer(100), CommandResponse::Integer(200)]
    ));
    let nodes = arr(map_get(shard_b, "nodes").clone());
    let health: Vec<(String, String, String)> = nodes
        .iter()
        .map(|n| {
            (
                bulk(map_get(n, "id")),
                bulk(map_get(n, "role")),
                bulk(map_get(n, "health")),
            )
        })
        .collect();
    assert_eq!(
        health,
        vec![
            (b.clone(), "master".into(), "online".into()),
            (e.clone(), "replica".into(), "loading".into()),
            (f.clone(), "replica".into(), "fail".into()),
        ]
    );
    node(&m, &e, |n| n.offset = 10);
    let shards = arr(m.shards_reply());
    let any_online_replica = shards.iter().any(|s| {
        arr(map_get(s, "nodes").clone())
            .iter()
            .any(|n| bulk(map_get(n, "id")) == e && bulk(map_get(n, "health")) == "online")
    });
    assert!(any_online_replica, "a replica with an offset is online");
}

// ---------------------------------------------------------------------------
// Saved configuration
// ---------------------------------------------------------------------------

#[test]
fn saveconfig_writes_a_private_version_2_file() {
    let dir = tmp_dir("save");
    let path = dir.join("cluster.json");
    let cfg = ClusterConfig {
        config_path: Some(path.clone()),
        ..Default::default()
    };
    let m = ClusterManager::new("127.0.0.1".into(), 7000, 17000, cfg);
    let _ = std::fs::remove_file(&path);
    ok(c(&m, &["SAVECONFIG"]));
    let text = std::fs::read_to_string(&path).unwrap();
    let v: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(v["version"], 2);
    assert_eq!(v["myself"], m.node_id());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    std::fs::remove_file(&path).unwrap();
    m.save_now();
    assert!(path.exists());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn an_unwritable_config_path_does_not_stop_the_node() {
    let dir = tmp_dir("unwritable");
    let path = dir.join("missing-dir").join("cluster.json");
    let cfg = ClusterConfig {
        config_path: Some(path.clone()),
        ..Default::default()
    };
    let m = ClusterManager::new("127.0.0.1".into(), 7000, 17000, cfg);
    m.add_slots(&[1]).unwrap();
    assert_eq!(m.my_slot_ranges(), vec![(1, 1)]);
    assert!(!path.exists());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn version_1_config_files_are_still_read() {
    let dir = tmp_dir("v1");
    let path = dir.join("cluster.json");
    let me = nid('a');
    let text = serde_json::json!({
        "node_id": me,
        "slot_owners": [[0, 99, me], [100, 199, nid('b')], [300, 200, me], [16000, 20000, me]],
        "known_nodes": [["127.0.0.1", 7001]],
    });
    std::fs::write(&path, text.to_string()).unwrap();
    let cfg = ClusterConfig {
        config_path: Some(path.clone()),
        ..Default::default()
    };
    let m = ClusterManager::new("127.0.0.1".into(), 7000, 17000, cfg);
    assert_eq!(m.node_id(), me);
    assert_eq!(
        m.my_slot_ranges(),
        vec![(0, 99)],
        "only its own, valid ranges"
    );
    assert_eq!(m.slot_owner(150), None);
    let st = m.state.lock();
    let met: Vec<(u16, u16, bool)> = st
        .nodes
        .values()
        .filter(|n| n.id != me)
        .map(|n| (n.port, n.cport, n.handshake))
        .collect();
    assert_eq!(met, vec![(7001, 17001, true)], "known nodes are met again");
    drop(st);

    // Garbage: a fresh node.
    std::fs::write(&path, "not json").unwrap();
    let cfg = ClusterConfig {
        config_path: Some(path),
        ..Default::default()
    };
    let fresh = ClusterManager::new("127.0.0.1".into(), 7000, 17000, cfg);
    assert_ne!(fresh.node_id(), me);
    assert!(fresh.my_slot_ranges().is_empty());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn version_2_files_skip_bad_ranges_and_keep_migrations() {
    let dir = tmp_dir("v2");
    let path = dir.join("cluster.json");
    let (me, b) = (nid('a'), nid('b'));
    let saved = Saved {
        version: 2,
        myself: me.clone(),
        current_epoch: 3,
        last_vote_epoch: 2,
        nodes: vec![
            Node::new(me.clone(), "10.0.0.1".into(), 1, 2),
            Node::new(b.clone(), "127.0.0.1".into(), 7001, 17001),
        ],
        slots: vec![
            (0, 9, me.clone()),
            (20, 10, me.clone()),
            (16380, 20000, me.clone()),
        ],
        migrating: vec![(3, b.clone()), (20000, b.clone())],
        importing: vec![(50, b.clone())],
    };
    std::fs::write(&path, serde_json::to_string(&saved).unwrap()).unwrap();
    let cfg = ClusterConfig {
        config_path: Some(path),
        ..Default::default()
    };
    let m = ClusterManager::new("127.0.0.1".into(), 7000, 17000, cfg);
    assert_eq!(m.node_id(), me);
    assert_eq!(m.my_slot_ranges(), vec![(0, 9)]);
    assert_eq!(m.migrating_to(3), Some(("127.0.0.1".into(), 7001)));
    assert!(m.is_importing(50));
    let st = m.state.lock();
    assert_eq!(st.migrating.len(), 1, "slot 20000 is out of the table");
    assert_eq!((st.current_epoch, st.last_vote_epoch), (3, 2));
    assert_eq!(
        st.nodes[&me].ip, "127.0.0.1",
        "the address is the one this run was started with"
    );
    drop(st);
    let _ = std::fs::remove_dir_all(dir);
}

// ---------------------------------------------------------------------------
// Bus messages
// ---------------------------------------------------------------------------

#[test]
fn messages_from_myself_or_strangers_change_nothing() {
    let m = mgr();
    let mut h = hdr(&m.node_id(), 7000, None, 0, vec![]);
    h.current_epoch = 50;
    m.handle(ping(h));
    assert_eq!(m.state.lock().current_epoch, 0, "my own echo is ignored");
    // A FAIL or UPDATE from an unknown node: not admitted.
    m.handle(Message::Fail {
        h: hdr(&nid('b'), 7001, None, 0, vec![]),
        node: m.node_id(),
    });
    m.handle(Message::Update {
        h: hdr(&nid('c'), 7002, None, 0, vec![]),
        node: m.node_id(),
        config_epoch: 9,
        slots: vec![(0, 10)],
    });
    // A PONG that answers no handshake of ours.
    m.handle(pong(hdr(&nid('d'), 7003, None, 0, vec![])));
    assert_eq!(m.state.lock().nodes.len(), 1);
}

#[test]
fn a_known_node_updates_its_address_and_role() {
    let m = mgr();
    let (b, cc) = (nid('b'), nid('c'));
    add_node(&m, &b, 7001, None, 1);
    add_node(&m, &cc, 7002, None, 1);
    own(&m, 0, 9, &b);
    let mut h = hdr(&b, 7005, None, 1, vec![]);
    h.hostname = "bee".into();
    m.handle(ping(h));
    assert_eq!(m.slot_owner_addr(5), Some(("127.0.0.1".into(), 7005)));
    assert_eq!(m.state.lock().nodes[&b].hostname, "bee");
    // b says it now replicates c: it serves nothing any more.
    m.handle(ping(hdr(&b, 7005, Some(&cc), 1, vec![])));
    assert_eq!(m.slot_owner(5), None);
    assert_eq!(
        m.state.lock().nodes[&b].master.as_deref(),
        Some(cc.as_str())
    );
}

#[test]
fn a_pong_clears_fail_unless_a_serving_master_failed_recently() {
    let m = mgr();
    let (b, cc, d) = (nid('b'), nid('c'), nid('d'));
    add_node(&m, &b, 7001, None, 1);
    add_node(&m, &cc, 7002, Some(&b), 0);
    add_node(&m, &d, 7003, None, 1);
    own(&m, 0, 9, &b);
    let now = now_ms();
    for id in [&b, &cc, &d] {
        node(&m, id, |n| {
            n.fail = true;
            n.fail_time = now;
        });
    }
    m.handle(pong(hdr(&b, 7001, None, 1, vec![])));
    m.handle(pong(hdr(&cc, 7002, Some(&b), 1, vec![])));
    m.handle(pong(hdr(&d, 7003, None, 1, vec![])));
    {
        let st = m.state.lock();
        assert!(
            st.nodes[&b].fail,
            "a serving master stays failed for a while"
        );
        assert!(!st.nodes[&cc].fail, "a replica is cleared at once");
        assert!(
            !st.nodes[&d].fail,
            "a master serving nothing is cleared at once"
        );
        assert!(st.nodes[&cc].pong_recv > 0);
    }
    node(&m, &b, |n| n.fail_time = now - 31_000);
    m.handle(pong(hdr(&b, 7001, None, 1, vec![])));
    assert!(
        !m.state.lock().nodes[&b].fail,
        "after 2 × node timeout it is cleared"
    );
}

#[test]
fn fail_messages_mark_others_never_myself() {
    let m = mgr();
    let (b, cc) = (nid('b'), nid('c'));
    add_node(&m, &b, 7001, None, 1);
    add_node(&m, &cc, 7002, None, 1);
    m.handle(Message::Fail {
        h: hdr(&b, 7001, None, 1, vec![]),
        node: m.node_id(),
    });
    m.handle(Message::Fail {
        h: hdr(&b, 7001, None, 1, vec![]),
        node: nid('z'),
    });
    m.handle(Message::Fail {
        h: hdr(&b, 7001, None, 1, vec![]),
        node: cc.clone(),
    });
    let st = m.state.lock();
    assert!(!st.nodes[&st.myself].fail);
    assert!(st.nodes[&cc].fail);
    assert!(st.nodes[&cc].fail_time > 0);
    assert!(!st.nodes.contains_key(&nid('z')));
}

#[test]
fn a_stale_update_is_ignored() {
    let m = mgr();
    let (b, cc) = (nid('b'), nid('c'));
    add_node(&m, &b, 7001, None, 5);
    add_node(&m, &cc, 7002, None, 1);
    own(&m, 0, 9, &b);
    m.handle(Message::Update {
        h: hdr(&cc, 7002, None, 1, vec![]),
        node: b.clone(),
        config_epoch: 3,
        slots: vec![(0, 20)],
    });
    assert_eq!(m.slot_owner(15), None);
    assert_eq!(m.state.lock().nodes[&b].config_epoch, 5);
}

#[test]
fn auth_acks_from_a_majority_win_the_election() {
    let m = mgr();
    let host = with_host(&m);
    let (a, bb, mm, x) = (nid('a'), nid('b'), nid('c'), nid('d'));
    add_node(&m, &a, 7001, None, 1);
    add_node(&m, &bb, 7002, None, 2);
    add_node(&m, &mm, 7003, None, 3);
    add_node(&m, &x, 7004, None, 4);
    own(&m, 0, 99, &mm);
    own(&m, 100, 199, &a);
    own(&m, 200, 299, &bb);
    set_master_of_me(&m, Some(&mm));
    node(&m, &mm, |n| n.fail = true);
    {
        let mut st = m.state.lock();
        st.current_epoch = 5;
        st.election.sent = true;
        st.election.epoch = 5;
    }
    let ack = |id: &str, port: u16, epoch: u64| {
        let mut h = hdr(id, port, None, epoch, vec![]);
        h.current_epoch = 5;
        Message::AuthAck { h }
    };
    m.handle(ack(&x, 7004, 4)); // serves nothing: no vote
    m.handle(ack(&a, 7001, 1));
    assert!(m.is_replica(), "one vote of three");
    assert_eq!(m.state.lock().election.votes.len(), 1);
    m.handle(ack(&bb, 7002, 2));
    assert!(!m.is_replica(), "two of three: elected");
    assert_eq!(m.my_slot_ranges(), vec![(0, 99)]);
    assert_eq!(m.state.lock().nodes[&m.node_id()].config_epoch, 5);
    assert_eq!(host.log(), vec!["promote"]);
}

#[test]
fn mfstart_pauses_clients_and_the_cron_releases_them() {
    let m = mgr();
    let host = with_host(&m);
    let (r, o) = (nid('1'), nid('2'));
    m.add_slots(&[0, 1]).unwrap();
    add_node(&m, &r, 7001, Some(&m.node_id()), 0);
    add_node(&m, &o, 7002, Some(&nid('f')), 0);
    m.handle(Message::MfStart {
        h: hdr(&o, 7002, Some(&nid('f')), 0, vec![]),
    });
    assert!(m.state.lock().mf.is_none(), "not my replica");
    let (_, fx) = locked(&m, |st, fx| {
        m.handle_locked(
            st,
            fx,
            Message::MfStart {
                h: hdr(&r, 7001, Some(&m.node_id()), 0, vec![]),
            },
            now_ms(),
        )
    });
    assert_eq!(fx.pause, Some(10_000));
    assert!(
        kinds(&fx).contains(&(r.clone(), "ping")),
        "the offset goes out at once"
    );
    assert!(m.header(&m.state.lock()).paused);
    // Through `handle`, the host is told.
    m.state.lock().mf = None;
    m.handle(Message::MfStart {
        h: hdr(&r, 7001, Some(&m.node_id()), 0, vec![]),
    });
    assert_eq!(host.log(), vec!["pause 10000"]);
    let (_, fx) = locked(&m, |st, fx| m.cron_locked(st, fx, now_ms() + 20_000));
    assert_eq!(fx.pause, Some(0));
    assert!(m.state.lock().mf.is_none());
}

#[test]
fn publish_messages_reach_the_host() {
    let m = mgr();
    let host = with_host(&m);
    let b = nid('b');
    add_node(&m, &b, 7001, None, 1);
    m.handle(Message::Publish {
        h: hdr(&b, 7001, None, 1, vec![]),
        channel: hex::encode(b"news"),
        message: hex::encode(b"hi"),
        shard: true,
    });
    m.handle(Message::Publish {
        h: hdr(&b, 7001, None, 1, vec![]),
        channel: "zz".into(),
        message: hex::encode(b"hi"),
        shard: false,
    });
    assert_eq!(
        host.log(),
        vec!["publish news hi true"],
        "bad hex is dropped"
    );
}

#[test]
fn equal_config_epochs_make_the_smaller_id_move_on() {
    let m = mgr();
    let big = nid('f');
    assert!(m.node_id() < big);
    m.handle(ping(hdr(&big, 7001, None, 0, vec![])));
    let st = m.state.lock();
    assert_eq!(st.current_epoch, 1);
    assert_eq!(st.nodes[&st.myself].config_epoch, 1);
}

#[test]
fn a_replica_records_its_paused_masters_offset() {
    let m = mgr();
    let b = nid('b');
    add_node(&m, &b, 7001, None, 1);
    own(&m, 0, 9, &b);
    set_master_of_me(&m, Some(&b));
    m.state.lock().election.manual = Some(Manual {
        deadline: now_ms() + 5000,
        master_offset: None,
        ready: false,
    });
    let mut h = hdr(&b, 7001, None, 1, vec![]);
    h.offset = 42;
    m.handle(ping(h.clone()));
    assert_eq!(
        m.state
            .lock()
            .election
            .manual
            .as_ref()
            .unwrap()
            .master_offset,
        None,
        "not paused yet"
    );
    h.paused = true;
    m.handle(ping(h));
    assert_eq!(
        m.state
            .lock()
            .election
            .manual
            .as_ref()
            .unwrap()
            .master_offset,
        Some(42)
    );
}

// ---------------------------------------------------------------------------
// Slot claims
// ---------------------------------------------------------------------------

#[test]
fn claims_spare_imported_slots_and_ties() {
    let m = mgr();
    let (b, cc) = (nid('b'), nid('c'));
    add_node(&m, &b, 7001, None, 3);
    add_node(&m, &cc, 7002, None, 1);
    own(&m, 7, 8, &b);
    ok(c(&m, &["SETSLOT", "7", "IMPORTING", &b]));
    m.handle(ping(hdr(&cc, 7002, None, 9, vec![(7, 7)])));
    assert_eq!(
        m.slot_owner(7),
        Some(b.clone()),
        "importing: SETSLOT NODE settles it"
    );
    let d = nid('d');
    add_node(&m, &d, 7003, None, 3);
    m.handle(ping(hdr(&d, 7003, None, 3, vec![(8, 8)])));
    assert_eq!(m.slot_owner(8), Some(b), "a tie keeps the owner");
}

#[test]
fn a_replica_follows_whoever_took_its_masters_last_slot() {
    let m = mgr();
    let host = with_host(&m);
    let (mm, cc) = (nid('b'), nid('c'));
    add_node(&m, &mm, 7001, None, 1);
    add_node(&m, &cc, 7002, None, 1);
    own(&m, 0, 5, &mm);
    set_master_of_me(&m, Some(&mm));
    m.handle(ping(hdr(&cc, 7002, None, 4, vec![(0, 5)])));
    assert_eq!(m.my_master_addr(), Some(("127.0.0.1".into(), 7002)));
    assert_eq!(host.log(), vec!["replicate 127.0.0.1:7002"]);
}

#[test]
fn becoming_a_replica_drops_slots_migrations_and_a_pending_pause() {
    let m = mgr();
    let b = nid('b');
    add_node(&m, &b, 7001, None, 1);
    m.add_slots(&[0, 1, 2]).unwrap();
    ok(c(&m, &["SETSLOT", "0", "MIGRATING", &b]));
    m.state.lock().mf = Some((b.clone(), now_ms() + 1000));
    let (_, fx) = locked(&m, |st, fx| m.become_replica_of(st, fx, "unknown-node"));
    assert!(fx.replicate.is_none() && fx.sends.is_empty());
    assert!(!m.is_replica(), "an unknown master is not followed");
    let (_, fx) = locked(&m, |st, fx| m.become_replica_of(st, fx, &b));
    assert_eq!(fx.pause, Some(0), "the paused clients are released");
    assert_eq!(fx.replicate, Some(("127.0.0.1".into(), 7001)));
    assert_eq!(kinds(&fx), vec![(b.clone(), "pong")]);
    let st = m.state.lock();
    assert!(st
        .owners
        .iter()
        .all(|o| o.as_deref() != Some(st.myself.as_str())));
    assert!(st.migrating.is_empty() && st.mf.is_none());
}

// ---------------------------------------------------------------------------
// Gossip, failure reports, votes, takeover
// ---------------------------------------------------------------------------

#[test]
fn failure_reports_come_from_serving_masters_only() {
    let m = mgr();
    let (b, cc, d) = (nid('b'), nid('c'), nid('d'));
    add_node(&m, &b, 7001, None, 1);
    add_node(&m, &cc, 7002, None, 1);
    add_node(&m, &d, 7003, None, 1);
    own(&m, 0, 9, &b);
    let gossip_from = |from: &str, port: u16, pfail: bool| Message::Ping {
        h: hdr(from, port, None, 1, vec![]),
        ping_id: String::new(),
        gossip: vec![seen(&cc, 7002, pfail, false)],
    };
    m.handle(gossip_from(&d, 7003, true));
    assert!(matches!(
        c(&m, &["COUNT-FAILURE-REPORTS", &cc]),
        CommandResponse::Integer(0)
    ));
    m.handle(gossip_from(&b, 7001, true));
    assert!(matches!(
        c(&m, &["COUNT-FAILURE-REPORTS", &cc]),
        CommandResponse::Integer(1)
    ));
    m.handle(gossip_from(&b, 7001, false));
    assert!(matches!(
        c(&m, &["COUNT-FAILURE-REPORTS", &cc]),
        CommandResponse::Integer(0)
    ));
}

/// A master asked for a vote by `r`, replica of the failed `mm`.
fn voter() -> (ClusterManager, String, String) {
    let m = mgr();
    let (mm, r) = (nid('b'), nid('c'));
    add_node(&m, &mm, 7001, None, 1);
    add_node(&m, &r, 7002, Some(&mm), 0);
    own(&m, 0, 9, &m.node_id());
    own(&m, 10, 19, &mm);
    node(&m, &mm, |n| n.fail = true);
    m.state.lock().current_epoch = 7;
    (m, mm, r)
}

fn ask(m: &ClusterManager, h: &Header, force: bool, slots: &[(u16, u16)]) -> bool {
    let (_, fx) = locked(m, |st, fx| m.vote(st, fx, h, force, 1, slots, now_ms()));
    let voted = !fx.sends.is_empty();
    assert_eq!(voted, m.state.lock().last_vote_epoch == 7);
    voted
}

#[test]
fn votes_are_refused_for_every_redis_reason() {
    let req = |r: &str, mm: Option<&str>, epoch: u64| {
        let mut h = hdr(r, 7002, mm, 1, vec![]);
        h.current_epoch = epoch;
        h
    };
    // Granted.
    let (m, mm, r) = voter();
    assert!(ask(&m, &req(&r, Some(mm.as_str()), 7), false, &[(10, 19)]));

    // A replica does not vote.
    let (m, mm, r) = voter();
    set_master_of_me(&m, Some(&mm));
    assert!(!ask(&m, &req(&r, Some(mm.as_str()), 7), false, &[(10, 19)]));
    // A master serving nothing does not vote.
    let (m, mm, r) = voter();
    m.del_slots(&(0..10).collect::<Vec<_>>()).unwrap();
    assert!(!ask(&m, &req(&r, Some(mm.as_str()), 7), false, &[(10, 19)]));
    // A request from an older epoch.
    let (m, mm, r) = voter();
    assert!(!ask(&m, &req(&r, Some(mm.as_str()), 6), false, &[(10, 19)]));
    // From a master, or a replica of an unknown master.
    let (m, _, r) = voter();
    assert!(!ask(&m, &req(&r, None, 7), false, &[(10, 19)]));
    assert!(!ask(&m, &req(&r, Some("unknown"), 7), false, &[(10, 19)]));
    // The master is not failed: only a forced (manual) request passes.
    let (m, mm, r) = voter();
    node(&m, &mm, |n| n.fail = false);
    assert!(!ask(&m, &req(&r, Some(mm.as_str()), 7), false, &[(10, 19)]));
    assert!(ask(&m, &req(&r, Some(mm.as_str()), 7), true, &[(10, 19)]));
    // Voted for this master's replicas recently.
    let (m, mm, r) = voter();
    node(&m, &mm, |n| n.voted_time = now_ms());
    assert!(!ask(&m, &req(&r, Some(mm.as_str()), 7), false, &[(10, 19)]));
    // A slot of the request is owned with a newer epoch than the master's.
    let (m, mm, r) = voter();
    node(&m, &m.node_id(), |n| n.config_epoch = 5);
    assert!(!ask(&m, &req(&r, Some(mm.as_str()), 7), false, &[(0, 0)]));
}

#[test]
fn takeover_only_for_a_replica_and_raises_the_current_epoch() {
    let m = mgr();
    let (_, fx) = locked(&m, |st, fx| m.take_over(st, fx, 9, "test"));
    assert!(!fx.promote, "a master has nothing to take over");
    let mm = nid('b');
    add_node(&m, &mm, 7001, None, 1);
    own(&m, 0, 9, &mm);
    set_master_of_me(&m, Some(&mm));
    m.state.lock().current_epoch = 3;
    let (_, fx) = locked(&m, |st, fx| m.take_over(st, fx, 9, "test"));
    assert!(fx.promote);
    assert_eq!(kinds(&fx), vec![(mm.clone(), "pong")]);
    let st = m.state.lock();
    assert_eq!(st.current_epoch, 9);
    assert_eq!(st.nodes[&st.myself].config_epoch, 9);
    assert_eq!(st.owners[0].as_deref(), Some(st.myself.as_str()));
}

// ---------------------------------------------------------------------------
// Cron
// ---------------------------------------------------------------------------

#[test]
fn cron_pings_meets_marks_pfail_and_expires_handshakes() {
    let m = mgr();
    let b = nid('b');
    add_node(&m, &b, 7001, None, 1);
    m.meet("127.0.0.1".into(), 7002, 17002).unwrap();
    let now = now_ms();
    {
        let mut st = m.state.lock();
        st.blacklist.insert(nid('z'), now - 1);
        st.blacklist.insert(nid('y'), now + 60_000);
        let n = st.nodes.get_mut(&b).unwrap();
        n.fail_reports.insert(nid('c'), now - 31_000);
        n.fail_reports.insert(nid('d'), now);
    }
    let (_, fx) = locked(&m, |st, fx| m.cron_locked(st, fx, now));
    let hs = m
        .state
        .lock()
        .nodes
        .values()
        .find(|n| n.handshake)
        .unwrap()
        .id
        .clone();
    let mut got = kinds(&fx);
    got.sort();
    let mut want = vec![(b.clone(), "ping"), (hs.clone(), "meet")];
    want.sort();
    assert_eq!(got, want);
    let receiver_of = |id: &str| fx.sends.iter().find(|s| s.0 == id).unwrap().2.clone();
    assert_eq!(receiver_of(&hs), crate::auth::UNBOUND_RECEIVER);
    assert_eq!(receiver_of(&b), b);
    {
        let st = m.state.lock();
        assert!(!st.blacklist.contains_key(&nid('z')));
        assert!(st.blacklist.contains_key(&nid('y')));
        assert_eq!(st.nodes[&b].fail_reports.len(), 1, "old reports expire");
        assert_eq!(st.nodes[&b].ping_sent, now);
    }
    // No pong for longer than the node timeout: PFAIL; the handshake is
    // given up.
    let later = now + 16_000;
    let _ = locked(&m, |st, fx| m.cron_locked(st, fx, later));
    let st = m.state.lock();
    assert!(st.nodes[&b].pfail);
    assert!(!st.nodes.contains_key(&hs));
}

#[test]
fn a_bus_address_may_be_a_host_name() {
    let m = mgr();
    let b = nid('b');
    add_node(&m, &b, 7001, None, 1);
    node(&m, &b, |n| n.ip = "localhost".into());
    let (_, fx) = locked(&m, |st, fx| {
        m.send_to(st, fx, &b, Message::AuthAck { h: m.header(st) });
        let me = st.myself.clone();
        m.send_to(st, fx, &me, Message::AuthAck { h: m.header(st) });
    });
    assert_eq!(fx.sends.len(), 1, "never to myself");
    assert!(fx.sends[0].1.ip().is_loopback());
    assert_eq!(fx.sends[0].1.port(), 17001);
}

/// me and `r2` replicate `m1`; `m2` lost its replicas long enough ago.
fn migration_setup(cfg: ClusterConfig, r2: &str) -> (ClusterManager, String, String) {
    let m = ClusterManager::new("127.0.0.1".into(), 7000, 17000, cfg);
    let (m1, m2) = (nid('b'), nid('c'));
    add_node(&m, &m1, 7001, None, 1);
    add_node(&m, &m2, 7002, None, 2);
    add_node(&m, r2, 7003, Some(&m1), 0);
    own(&m, 0, 8191, &m1);
    own(&m, 8192, 16383, &m2);
    set_master_of_me(&m, Some(&m1));
    node(&m, &m2, |n| n.had_replicas = true);
    assert!(m.is_up());
    (m, m1, m2)
}

fn migrate(m: &ClusterManager, now: u64) -> Effects {
    locked(m, |st, fx| m.replica_migration_cron(st, fx, now)).1
}

#[test]
fn a_spare_replica_migrates_to_an_orphaned_master() {
    let (m, _m1, m2) = migration_setup(ClusterConfig::default(), &nid('f'));
    let now = now_ms();
    let fx = migrate(&m, now);
    assert!(fx.replicate.is_none(), "orphaned just now: wait");
    assert_eq!(m.state.lock().nodes[&m2].orphaned_since, now);
    let fx = migrate(&m, now + REPLICA_MIGRATION_DELAY_MS + 1);
    assert_eq!(fx.replicate, Some(("127.0.0.1".into(), 7002)));
    let st = m.state.lock();
    assert_eq!(st.nodes[&st.myself].master.as_deref(), Some(m2.as_str()));
}

#[test]
fn replica_migration_holds_back_when_it_should() {
    let orphan_then_migrate = |m: &ClusterManager| {
        let now = now_ms();
        let _ = migrate(m, now);
        migrate(m, now + REPLICA_MIGRATION_DELAY_MS + 1).replicate
    };
    // Disabled.
    let cfg = ClusterConfig {
        allow_replica_migration: false,
        ..Default::default()
    };
    let (m, _, _) = migration_setup(cfg, &nid('f'));
    assert!(orphan_then_migrate(&m).is_none());
    // My master is failing.
    let (m, m1, _) = migration_setup(ClusterConfig::default(), &nid('f'));
    node(&m, &m1, |n| n.pfail = true);
    assert!(orphan_then_migrate(&m).is_none());
    // My master would be left under the barrier.
    let cfg = ClusterConfig {
        migration_barrier: 2,
        ..Default::default()
    };
    let (m, _, _) = migration_setup(cfg, &nid('f'));
    assert!(orphan_then_migrate(&m).is_none());
    // Another sibling has the smaller id: it goes, not me.
    let (m, _, _) = migration_setup(ClusterConfig::default(), &nid('0'));
    assert!(orphan_then_migrate(&m).is_none());
    // A master is no candidate.
    let (m, _, _) = migration_setup(ClusterConfig::default(), &nid('f'));
    set_master_of_me(&m, None);
    assert!(orphan_then_migrate(&m).is_none());
}

// ---------------------------------------------------------------------------
// Elections
// ---------------------------------------------------------------------------

/// me replicates `mm` (slots 0..99); `a` is another master.
fn election_setup() -> (ClusterManager, Arc<Host>, String, String) {
    let m = mgr();
    let host = with_host(&m);
    let (mm, a) = (nid('b'), nid('c'));
    add_node(&m, &mm, 7001, None, 1);
    add_node(&m, &a, 7002, None, 2);
    own(&m, 0, 99, &mm);
    own(&m, 100, 199, &a);
    set_master_of_me(&m, Some(&mm));
    (m, host, mm, a)
}

fn elect(m: &ClusterManager, now: u64) -> Effects {
    locked(m, |st, fx| m.election_cron(st, fx, now)).1
}

#[test]
fn no_election_without_a_known_serving_master() {
    let (m, _, mm, _) = election_setup();
    m.state.lock().election.auth_time = 123;
    set_master_of_me(&m, Some("unknown"));
    assert!(elect(&m, now_ms()).sends.is_empty());
    assert_eq!(m.state.lock().election.auth_time, 123);
    set_master_of_me(&m, Some(&mm));
    m.del_slots(&(0..100).collect::<Vec<_>>()).unwrap();
    assert!(elect(&m, now_ms()).sends.is_empty());
    assert_eq!(m.state.lock().election.auth_time, 123);
}

#[test]
fn a_manual_failover_times_out() {
    let (m, _, _, _) = election_setup();
    let now = now_ms();
    m.state.lock().election = Election {
        auth_time: 5,
        manual: Some(Manual {
            deadline: now - 1,
            master_offset: None,
            ready: false,
        }),
        ..Default::default()
    };
    assert!(elect(&m, now).sends.is_empty());
    let st = m.state.lock();
    assert!(st.election.manual.is_none());
    assert_eq!(st.election.auth_time, 0);
}

#[test]
fn a_manual_failover_waits_for_the_paused_offset_then_asks_with_force() {
    let (m, host, mm, a) = election_setup();
    let now = now_ms();
    m.state.lock().election.manual = Some(Manual {
        deadline: now + 5000,
        master_offset: Some(100),
        ready: false,
    });
    host.offset.store(50, Ordering::Relaxed);
    assert!(elect(&m, now).sends.is_empty(), "still behind the master");
    assert!(!m.state.lock().election.manual.as_ref().unwrap().ready);
    host.offset.store(100, Ordering::Relaxed);
    let fx = elect(&m, now);
    assert_eq!(kinds(&fx), vec![(mm, "auth-req"), (a, "auth-req")]);
    assert!(fx
        .sends
        .iter()
        .all(|s| matches!(&s.3, Message::AuthRequest { force: true, master_slots, .. } if master_slots.as_slice() == [(0, 99)])));
    let st = m.state.lock();
    assert!(st.election.sent);
    assert_eq!(st.election.epoch, 1);
    assert_eq!(st.current_epoch, 1);
    assert!(st.election.manual.as_ref().unwrap().ready);
}

#[test]
fn a_stalled_forced_election_is_rescheduled_at_once() {
    let (m, _, _, _) = election_setup();
    let now = now_ms();
    m.state.lock().election = Election {
        auth_time: now - 100_000,
        sent: true,
        manual: Some(Manual {
            deadline: now + 5000,
            master_offset: None,
            ready: true,
        }),
        ..Default::default()
    };
    assert!(elect(&m, now).sends.is_empty());
    let st = m.state.lock();
    assert_eq!(st.election.auth_time, now, "forced: no delay");
    assert!(!st.election.sent);
}

#[test]
fn a_replica_behind_a_sibling_waits_longer() {
    let (m, _, mm, _) = election_setup();
    let r2 = nid('9');
    add_node(&m, &r2, 7009, Some(&mm), 0);
    node(&m, &r2, |n| n.offset = 500);
    node(&m, &mm, |n| n.fail = true);
    let now = now_ms();
    assert!(elect(&m, now).sends.is_empty(), "first, schedule");
    let at = m.state.lock().election.auth_time;
    assert!(
        (now + 1500..now + 2000).contains(&at),
        "500 ms + jitter + 1 s per better sibling: {}",
        at - now
    );
}

#[test]
fn a_missed_election_window_sends_nothing() {
    let (m, _, mm, _) = election_setup();
    node(&m, &mm, |n| n.fail = true);
    let now = now_ms();
    m.state.lock().election.auth_time = now - 30_001;
    assert!(elect(&m, now).sends.is_empty());
    let st = m.state.lock();
    assert!(!st.election.sent);
    assert_eq!(st.current_epoch, 0);
}

// ---------------------------------------------------------------------------
// With a real bus
// ---------------------------------------------------------------------------

#[tokio::test]
async fn publish_links_and_forget_with_a_bus() {
    use tokio::io::AsyncBufReadExt;
    let secret =
        crate::auth::ClusterSecret::new("a-cluster-secret-of-at-least-32-bytes!!").unwrap();
    let bus = Bus::new(secret.clone());
    let m = mgr();
    let host = Arc::new(Host::default());
    m.attach(bus.clone(), host.clone());

    // No other node: nothing to send.
    m.publish(b"ch", b"msg", false);
    assert_eq!(bus.sent.load(Ordering::Relaxed), 0);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cport = listener.local_addr().unwrap().port();
    let b = nid('b');
    {
        let mut st = m.state.lock();
        st.nodes.insert(
            b.clone(),
            Node::new(b.clone(), "127.0.0.1".into(), 7001, cport),
        );
    }
    // SPUBLISH goes to my replicas only: b is none.
    m.publish(b"ch", b"msg", true);
    assert_eq!(bus.sent.load(Ordering::Relaxed), 0);
    m.publish(b"ch", b"msg", false);
    assert_eq!(bus.sent.load(Ordering::Relaxed), 1);
    assert!(m.info().contains("cluster_stats_messages_sent:1\r\n"));

    let (sock, _) = tokio::time::timeout(std::time::Duration::from_secs(10), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut lines = tokio::io::BufReader::new(sock).lines();
    let line = tokio::time::timeout(std::time::Duration::from_secs(10), lines.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let mut memory = crate::auth::NonceMemory::new();
    let opened = crate::auth::Envelope::open(&line, &secret, now_ms(), &mut memory, &b).unwrap();
    assert!(opened.receiver_bound);
    match Message::decode(&opened.payload).unwrap() {
        Message::Publish {
            h,
            channel,
            message,
            shard,
        } => {
            assert_eq!(h.id, m.node_id());
            assert_eq!(hex::decode(channel).unwrap(), b"ch");
            assert_eq!(hex::decode(message).unwrap(), b"msg");
            assert!(!shard);
        }
        other => panic!("{other:?}"),
    }

    let links = arr(c(&m, &["LINKS"]));
    assert_eq!(links.len(), 1);
    assert_eq!(bulk(map_get(&links[0], "node")), b);
    assert_eq!(bulk(map_get(&links[0], "direction")), "to");

    // FORGET closes the link.
    ok(c(&m, &["FORGET", &b]));
    assert!(bus.links().is_empty());
    assert!(arr(c(&m, &["LINKS"])).is_empty());
}
