//! Broker behaviour around shard channels, counters and cleanup.

use bytes::Bytes;
use solikv_pubsub::broker::{shard_channel, split_shard, SHARD_PREFIX};
use solikv_pubsub::{PubSubBroker, PubSubMessage};

#[test]
fn shard_publish_reaches_only_shard_subscribers() {
    let broker = PubSubBroker::default();
    // No subscriber at all: nobody receives it.
    assert_eq!(broker.publish_shard(b"orders", Bytes::from("m0")), 0);

    let mut srx = broker.subscribe(shard_channel(b"orders"));
    let mut plain = broker.subscribe(Bytes::from("orders"));
    let mut pat = broker.psubscribe("*".to_string());

    assert_eq!(broker.publish_shard(b"orders", Bytes::from("m1")), 1);
    let msg = srx.try_recv().unwrap();
    assert_eq!(msg.message, Bytes::from("m1"));
    assert!(msg.pattern.is_none());
    let (name, is_shard) = split_shard(&msg.channel);
    assert_eq!(name, Bytes::from("orders"));
    assert!(is_shard);
    assert!(plain.try_recv().is_err(), "plain channel untouched");
    assert!(pat.try_recv().is_err(), "patterns never see shard channels");

    // A plain publish to the same name reaches the plain subscriber and the
    // pattern, not the shard subscriber.
    assert_eq!(broker.publish(Bytes::from("orders"), Bytes::from("m2")), 2);
    assert!(srx.try_recv().is_err());
    assert_eq!(plain.try_recv().unwrap().message, Bytes::from("m2"));
    assert_eq!(pat.try_recv().unwrap().pattern, Some(Bytes::from("*")));
}

#[test]
fn shard_channel_names() {
    let ch = shard_channel(b"x");
    assert!(ch.starts_with(SHARD_PREFIX));
    assert_eq!(ch.len(), SHARD_PREFIX.len() + 1);
    let (name, is_shard) = split_shard(&Bytes::from("x"));
    assert_eq!(name, Bytes::from("x"));
    assert!(!is_shard);
}

#[test]
fn counters_and_listings() {
    let broker = PubSubBroker::new();
    assert_eq!(broker.subscriber_count(&Bytes::from("a")), 0);
    let _a1 = broker.subscribe(Bytes::from("a"));
    let _a2 = broker.subscribe(Bytes::from("a"));
    let _b = broker.subscribe(Bytes::from("b"));
    let _p1 = broker.psubscribe("a*".into());
    let _p2 = broker.psubscribe("a*".into());
    assert_eq!(broker.subscriber_count(&Bytes::from("a")), 2);
    assert_eq!(broker.subscriber_count(&Bytes::from("b")), 1);

    let mut numsub = broker.numsub();
    numsub.sort();
    assert_eq!(numsub, vec![(Bytes::from("a"), 2), (Bytes::from("b"), 1)]);
    assert_eq!(broker.pattern_numsub(), vec![("a*".to_string(), 2)]);
    assert_eq!(broker.pattern_count(), 1);
    let mut chans = broker.channels();
    chans.sort();
    assert_eq!(chans, vec![Bytes::from("a"), Bytes::from("b")]);
}

#[test]
fn cleanup_drops_only_unsubscribed_entries() {
    let broker = PubSubBroker::new();
    let keep = broker.subscribe(Bytes::from("keep"));
    drop(broker.subscribe(Bytes::from("gone")));
    let keep_p = broker.psubscribe("k*".into());
    drop(broker.psubscribe("g*".into()));

    broker.cleanup();
    assert_eq!(broker.channels(), vec![Bytes::from("keep")]);
    assert_eq!(broker.pattern_numsub(), vec![("k*".to_string(), 1)]);

    // After the last pattern goes, publishing skips the pattern walk and
    // still delivers to exact subscribers.
    drop(keep_p);
    broker.cleanup();
    assert_eq!(broker.pattern_count(), 0);
    assert_eq!(broker.publish(Bytes::from("keep"), Bytes::from("x")), 1);
    drop(keep);
    broker.cleanup();
    assert!(broker.channels().is_empty());
    assert_eq!(broker.publish(Bytes::from("keep"), Bytes::from("x")), 0);

    // A pattern re-created after cleanup is counted again.
    let mut p = broker.psubscribe("k*".into());
    assert_eq!(broker.publish(Bytes::from("kk"), Bytes::from("y")), 1);
    assert_eq!(p.try_recv().unwrap().channel, Bytes::from("kk"));
}

#[test]
fn clones_share_state_and_message_size() {
    let broker = PubSubBroker::new();
    let other = broker.clone();
    let mut rx = broker.subscribe(Bytes::from("c"));
    assert_eq!(other.publish(Bytes::from("c"), Bytes::from("hello")), 1);
    let m = rx.try_recv().unwrap();
    assert_eq!(m.size(), 1 + 5 + 48);

    let with_pat = PubSubMessage {
        channel: Bytes::from("c"),
        message: Bytes::from("hello"),
        pattern: Some(Bytes::from("c*")),
    };
    assert_eq!(with_pat.size(), 1 + 5 + 2 + 48);
}

#[test]
fn non_utf8_channel_matches_only_match_all_patterns() {
    let broker = PubSubBroker::new();
    let mut star = broker.psubscribe("*".into());
    let _x = broker.psubscribe("x*".into());
    // A non-UTF-8 channel is matched as the empty string.
    assert_eq!(
        broker.publish(Bytes::from_static(b"x\xff"), Bytes::from("m")),
        1
    );
    assert_eq!(
        star.try_recv().unwrap().channel,
        Bytes::from_static(b"x\xff")
    );
}
