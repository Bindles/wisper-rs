# wisper

[![CI](https://github.com/Bindles/wisper-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/Bindles/wisper-rs/actions/workflows/ci.yml)

Typed publish/subscribe events for Rust.

**Ports:** the [`wisper`](https://github.com/krisleech/wisper) gem: subscribers
register for events and a publisher broadcasts them without knowing who
listens.

Part of [#rustports](https://github.com/Bindles/bindles#rust-ports-rustports).

Online: [GitHub][port-repo] · [Docs][port-docs] ·
[How and why][port-blog] · [Map][port-map].

[port-repo]: https://github.com/Bindles/wisper-rs
[port-docs]: https://bindles-rust-ports-7k5h3q.freebuff.site/docs/wisper
[port-blog]: https://bindles-rust-ports-7k5h3q.freebuff.site/blog/wisper-how-and-why
[port-map]: https://github.com/Bindles/bindles#rust-ports-rustports

## Install

Not on crates.io yet. Use a git dependency:

```toml
[dependencies]
wisper = { git = "https://github.com/Bindles/wisper-rs" }
```

Zero dependencies.

## Why

Wisper decouples "something happened" from "who cares". Rust already has the
type system for that; `wisper` adds a small runtime registry keyed by event
type, so listeners come and go and events stay typed.

## Quick start

```rust
use std::sync::{Arc, Mutex};
use wisper::EventBus;

let mut bus = EventBus::new();
let seen = Arc::new(Mutex::new(Vec::<String>::new()));
let log = Arc::clone(&seen);
let id = bus.subscribe(move |event: &String| log.lock().unwrap().push(event.clone()));

assert_eq!(bus.publish(&"hello".to_string()), 1);
assert_eq!(*seen.lock().unwrap(), vec!["hello".to_string()]);
assert_eq!(bus.listener_count::<String>(), 1);

assert!(bus.unsubscribe(id));
assert_eq!(bus.publish(&"again".to_string()), 0);
```

## API

| Item | Purpose |
|---|---|
| `EventBus::new()` / `Default` | Empty bus |
| `subscribe::<E>(listener)` | Register `Fn(&E) + Send + Sync + 'static`; returns `SubscriptionId` |
| `unsubscribe(id)` | Remove a listener; `true` only if it existed |
| `publish::<E>(&event)` | Call listeners for `E` in registration order; returns count called |
| `listener_count::<E>()` | Listeners registered for `E` |
| `total_listeners()` | Listeners across all event types |
| `clear()` | Remove all listeners |

## Behaviour notes

- Listeners are stored per concrete event type (`TypeId`), so publishing
  `Created` never calls a `Deleted` listener, and `publish` returns `0` when
  no listener is registered for that type.
- Call order is registration order. The handler receives a reference to the
  exact event value passed to `publish`.
- `unsubscribe` removes the id from whichever queue holds it and returns
  `false` for unknown or already-removed ids. Empty queues are dropped.
- `clear` removes every listener. Subscription ids are never reused, even
  after `clear`.
- `subscribe` uses `impl Fn(&E)`, so annotate the closure parameter
  (`|event: &Created| ...`) to tell the compiler the event type.
- Listeners are `Fn`, so captured state is changed through interior mutability
  (`Mutex`, `RefCell`, atomics).
- A listener panic unwinds out of `publish`: later listeners for that event do
  not run, and all subscriptions stay registered for the next publish.
- Removing a listener leaves the remaining order intact; a later `subscribe`
  always appends to the end of that event type's queue.

## Detailed example: typed domain events

```rust
use std::sync::{Arc, Mutex};
use wisper::EventBus;

#[derive(Debug)]
enum Event {
    Created(u64),
    Deleted(u64),
}

let mut bus = EventBus::new();
let seen = Arc::new(Mutex::new(Vec::<u64>::new()));
let log = Arc::clone(&seen);
let id = bus.subscribe(move |event: &Event| {
    if let Event::Created(id) = event {
        log.lock().unwrap().push(*id);
    }
});

assert_eq!(bus.publish(&Event::Created(7)), 1);
assert_eq!(bus.publish(&Event::Deleted(7)), 1);
assert_eq!(*seen.lock().unwrap(), vec![7]);
assert_eq!(bus.listener_count::<Event>(), 1);
assert!(bus.unsubscribe(id));
assert_eq!(bus.total_listeners(), 0);
```

## Errors and edge cases

- The bus has no error type: publishing without listeners, unsubscribing twice,
  or clearing an empty bus are all successful no-ops with a `0` or `false`
  result.
- `unsubscribe` accepts ids from any event type. An id that was already removed,
  cleared, or never issued returns `false` and changes no other listener.
- `publish` returns the number of listeners actually called. All registered
  listeners for that exact event type run once per publish call.
- Subscription ids come from a global atomic counter, so ids stay unique across
  separate buses and are never reused after `clear`.
- A listener that panics leaves later listeners uncalled for that publish call;
  the panic propagates to the caller and the bus keeps all registrations.
- `EventBus` is not `Clone` and mutations require `&mut self`, so publishing
  from inside a listener needs external coordination or a separate bus.

## Divergences and limits

- No global listeners, no subscriber filtering, no async delivery, and no
  listener priorities; every listener for the event type is called.
- `subscribe`, `unsubscribe`, `publish`, and `clear` take `&mut self`.
  Publishing to the same bus from inside a listener is not supported in 0.1.
- This crate has no dependencies.

## Tests

```sh
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
```

The suite covers typed delivery, registration order, event isolation, shared
references, unsubscribing, clear and id reuse, listener panic behavior,
reordering after removal, enum events and default construction.

## License

MIT. See [LICENSE](LICENSE).
