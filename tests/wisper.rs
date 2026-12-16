use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use wisper::EventBus;

#[derive(Debug, Clone, PartialEq)]
struct Created {
    id: u32,
    name: String,
}

#[derive(Debug, Clone, PartialEq)]
struct Deleted {
    id: u32,
}

#[test]
fn subscribe_and_publish_delivers_the_event() {
    let mut bus = EventBus::new();
    let seen = Arc::new(Mutex::new(Vec::<Created>::new()));
    let sink = Arc::clone(&seen);

    let id = bus.subscribe(move |event: &Created| sink.lock().unwrap().push(event.clone()));

    let event = Created {
        id: 7,
        name: "seven".to_string(),
    };
    assert_eq!(bus.publish(&event), 1);
    assert_eq!(
        *seen.lock().unwrap(),
        vec![Created {
            id: 7,
            name: "seven".to_string(),
        }]
    );
    assert_eq!(bus.listener_count::<Created>(), 1);
    assert!(bus.unsubscribe(id));
}

#[test]
fn multiple_listeners_are_called_in_registration_order() {
    let mut bus = EventBus::new();
    let log = Arc::new(Mutex::new(Vec::<&'static str>::new()));

    for label in ["first", "second", "third"] {
        let log = Arc::clone(&log);
        bus.subscribe(move |_event: &Created| log.lock().unwrap().push(label));
    }

    let event = Created {
        id: 1,
        name: "one".to_string(),
    };
    assert_eq!(bus.publish(&event), 3);
    assert_eq!(*log.lock().unwrap(), vec!["first", "second", "third"]);
}

#[test]
fn different_event_types_are_isolated() {
    let mut bus = EventBus::new();
    let created_hits = Arc::new(Mutex::new(Vec::<u32>::new()));
    let deleted_hits = Arc::new(Mutex::new(Vec::<u32>::new()));

    let sink = Arc::clone(&created_hits);
    bus.subscribe(move |event: &Created| sink.lock().unwrap().push(event.id));
    let sink = Arc::clone(&created_hits);
    bus.subscribe(move |event: &Created| sink.lock().unwrap().push(event.id + 100));
    let sink = Arc::clone(&deleted_hits);
    bus.subscribe(move |event: &Deleted| sink.lock().unwrap().push(event.id));

    assert_eq!(bus.listener_count::<Created>(), 2);
    assert_eq!(bus.listener_count::<Deleted>(), 1);
    assert_eq!(bus.listener_count::<String>(), 0);
    assert_eq!(bus.total_listeners(), 3);

    assert_eq!(
        bus.publish(&Created {
            id: 5,
            name: "five".to_string(),
        }),
        2
    );
    assert_eq!(*created_hits.lock().unwrap(), vec![5, 105]);
    assert!(deleted_hits.lock().unwrap().is_empty());

    assert_eq!(bus.publish(&Deleted { id: 9 }), 1);
    assert_eq!(*deleted_hits.lock().unwrap(), vec![9]);
    assert_eq!(bus.publish(&"unrelated".to_string()), 0);
}

#[test]
fn listener_receives_the_published_reference() {
    let mut bus = EventBus::new();
    let slot = Arc::new(Mutex::new(None));
    let sink = Arc::clone(&slot);

    bus.subscribe(move |event: &Created| {
        *sink.lock().unwrap() = Some(event as *const Created as usize);
    });

    let event = Created {
        id: 11,
        name: "eleven".to_string(),
    };
    let expected = &event as *const Created as usize;
    assert_eq!(bus.publish(&event), 1);
    assert_eq!(*slot.lock().unwrap(), Some(expected));
}

#[test]
fn unsubscribe_stops_delivery_and_returns_false_second_time() {
    let mut bus = EventBus::new();
    let hits = Arc::new(Mutex::new(Vec::<&'static str>::new()));

    let first = {
        let hits = Arc::clone(&hits);
        bus.subscribe(move |_event: &Created| hits.lock().unwrap().push("a"))
    };
    let second = {
        let hits = Arc::clone(&hits);
        bus.subscribe(move |_event: &Created| hits.lock().unwrap().push("b"))
    };
    assert_ne!(first, second);

    assert!(bus.unsubscribe(first));
    assert!(!bus.unsubscribe(first));
    assert_eq!(bus.listener_count::<Created>(), 1);

    let event = Created {
        id: 1,
        name: "x".to_string(),
    };
    assert_eq!(bus.publish(&event), 1);
    assert_eq!(*hits.lock().unwrap(), vec!["b"]);

    assert!(bus.unsubscribe(second));
    assert_eq!(bus.publish(&event), 0);
    assert_eq!(bus.listener_count::<Created>(), 0);
    assert_eq!(bus.total_listeners(), 0);
    assert_eq!(*hits.lock().unwrap(), vec!["b"]);
}

#[test]
fn unsubscribe_only_removes_the_given_id() {
    let mut bus = EventBus::new();
    let hits = Arc::new(AtomicUsize::new(0));
    let sink = Arc::clone(&hits);
    let created_id = bus.subscribe(move |_: &Created| {
        sink.fetch_add(1, Ordering::SeqCst);
    });
    let sink = Arc::clone(&hits);
    let deleted_id = bus.subscribe(move |_: &Deleted| {
        sink.fetch_add(10, Ordering::SeqCst);
    });

    assert!(bus.unsubscribe(created_id));
    assert_eq!(bus.listener_count::<Created>(), 0);
    assert_eq!(bus.listener_count::<Deleted>(), 1);
    assert_eq!(bus.total_listeners(), 1);

    assert_eq!(
        bus.publish(&Created {
            id: 1,
            name: "one".to_string(),
        }),
        0
    );
    assert_eq!(bus.publish(&Deleted { id: 1 }), 1);
    assert_eq!(hits.load(Ordering::SeqCst), 10);
    assert!(bus.unsubscribe(deleted_id));
    assert_eq!(bus.total_listeners(), 0);
}

#[test]
fn unsubscribe_unknown_id_returns_false_and_keeps_listeners() {
    let mut bus = EventBus::new();
    let other = {
        let mut other = EventBus::new();
        other.subscribe(|_: &Created| {})
    };
    let hits = Arc::new(AtomicUsize::new(0));
    let sink = Arc::clone(&hits);
    let live = bus.subscribe(move |_: &Created| {
        sink.fetch_add(1, Ordering::SeqCst);
    });

    assert!(!bus.unsubscribe(other));
    assert_eq!(bus.listener_count::<Created>(), 1);
    assert_eq!(
        bus.publish(&Created {
            id: 2,
            name: "two".to_string(),
        }),
        1
    );
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert!(bus.unsubscribe(live));
    assert!(!bus.unsubscribe(live));
}

#[test]
fn publish_with_no_listeners_returns_zero() {
    let mut bus = EventBus::new();
    assert_eq!(
        bus.publish(&Created {
            id: 1,
            name: "nobody".to_string(),
        }),
        0
    );
    assert_eq!(bus.publish(&Deleted { id: 1 }), 0);
    assert_eq!(bus.listener_count::<Created>(), 0);
    assert_eq!(bus.total_listeners(), 0);
}

#[test]
fn clear_removes_all_listeners_and_ids_stay_unique() {
    let mut bus = EventBus::new();
    let hits = Arc::new(AtomicUsize::new(0));

    let sink = Arc::clone(&hits);
    let created_id = bus.subscribe(move |_: &Created| {
        sink.fetch_add(1, Ordering::SeqCst);
    });
    let sink = Arc::clone(&hits);
    let deleted_id = bus.subscribe(move |_: &Deleted| {
        sink.fetch_add(1, Ordering::SeqCst);
    });
    assert_eq!(bus.total_listeners(), 2);

    bus.clear();
    assert_eq!(bus.total_listeners(), 0);
    assert_eq!(bus.listener_count::<Created>(), 0);
    assert_eq!(bus.listener_count::<Deleted>(), 0);
    assert_eq!(
        bus.publish(&Created {
            id: 1,
            name: "one".to_string(),
        }),
        0
    );
    assert_eq!(bus.publish(&Deleted { id: 1 }), 0);
    assert_eq!(hits.load(Ordering::SeqCst), 0);

    let sink = Arc::clone(&hits);
    let fresh = bus.subscribe(move |_: &Deleted| {
        sink.fetch_add(1, Ordering::SeqCst);
    });
    assert_ne!(fresh, created_id);
    assert_ne!(fresh, deleted_id);
    assert_eq!(bus.publish(&Deleted { id: 3 }), 1);
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[test]
fn new_listener_appends_after_middle_removal() {
    let mut bus = EventBus::new();
    let log = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let push = |log: &Arc<Mutex<Vec<&'static str>>>| {
        let log = Arc::clone(log);
        move |_: &Created| log.lock().unwrap().push("x")
    };
    let first = bus.subscribe(push(&log));
    let _second = bus.subscribe({
        let log = Arc::clone(&log);
        move |_: &Created| log.lock().unwrap().push("second")
    });
    let _third = bus.subscribe({
        let log = Arc::clone(&log);
        move |_: &Created| log.lock().unwrap().push("third")
    });
    assert!(bus.unsubscribe(first));
    let _fourth = bus.subscribe({
        let log = Arc::clone(&log);
        move |_: &Created| log.lock().unwrap().push("fourth")
    });
    let event = Created {
        id: 1,
        name: "order".to_string(),
    };
    assert_eq!(bus.publish(&event), 3);
    assert_eq!(*log.lock().unwrap(), vec!["second", "third", "fourth"]);
}

#[test]
fn panicking_listener_stops_later_listeners_and_stays_registered() {
    let mut bus = EventBus::new();
    let hits = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let first = Arc::clone(&hits);
    bus.subscribe(move |_: &Created| {
        first.lock().unwrap().push("first");
        panic!("listener panic");
    });
    let second = Arc::clone(&hits);
    bus.subscribe(move |_: &Created| second.lock().unwrap().push("second"));
    let event = Created {
        id: 2,
        name: "panic".to_string(),
    };
    let result = catch_unwind(AssertUnwindSafe(|| bus.publish(&event)));
    assert!(result.is_err());
    assert_eq!(*hits.lock().unwrap(), vec!["first"]);
    assert_eq!(bus.listener_count::<Created>(), 2);
    assert_eq!(bus.total_listeners(), 2);
    let result = catch_unwind(AssertUnwindSafe(|| bus.publish(&event)));
    assert!(result.is_err());
    assert_eq!(*hits.lock().unwrap(), vec!["first", "first"]);
}

#[test]
fn unit_events_work() {
    let mut bus = EventBus::new();
    let hits = Arc::new(AtomicUsize::new(0));
    let sink = Arc::clone(&hits);
    bus.subscribe(move |_: &()| {
        sink.fetch_add(1, Ordering::SeqCst);
    });

    assert_eq!(bus.listener_count::<()>(), 1);
    assert_eq!(bus.publish(&()), 1);
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[test]
fn default_bus_behaves_like_new() {
    let mut bus = EventBus::default();
    let seen = Arc::new(Mutex::new(Vec::<u32>::new()));
    let sink = Arc::clone(&seen);
    bus.subscribe(move |event: &u32| sink.lock().unwrap().push(*event));

    assert_eq!(bus.publish(&42_u32), 1);
    assert_eq!(*seen.lock().unwrap(), vec![42]);
}

#[test]
fn subscription_ids_are_unique_across_types() {
    let mut bus = EventBus::new();
    let first = bus.subscribe(|_: &Created| {});
    let second = bus.subscribe(|_: &Created| {});
    let third = bus.subscribe(|_: &Deleted| {});
    let fourth = bus.subscribe(|_: &u8| {});

    assert_ne!(first, second);
    assert_ne!(second, third);
    assert_ne!(third, fourth);
    assert_ne!(first, fourth);
    assert_eq!(bus.total_listeners(), 4);
}
