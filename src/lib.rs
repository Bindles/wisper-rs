//! Typed publish/subscribe events shaped like the [`wisper`](https://github.com/krisleech/wisper) gem.
//!
//! An [`EventBus`] keeps listeners grouped by event type. Publishing an event
//! calls only the listeners registered for that concrete type, in registration
//! order, and returns how many listeners were called.
//!
//! ```
//! use std::sync::{Arc, Mutex};
//! use wisper::EventBus;
//!
//! let mut bus = EventBus::new();
//! let seen = Arc::new(Mutex::new(Vec::<String>::new()));
//! let log = Arc::clone(&seen);
//! let id = bus.subscribe(move |event: &String| log.lock().unwrap().push(event.clone()));
//!
//! assert_eq!(bus.publish(&"hello".to_string()), 1);
//! assert_eq!(*seen.lock().unwrap(), vec!["hello".to_string()]);
//!
//! assert!(bus.unsubscribe(id));
//! assert_eq!(bus.publish(&"again".to_string()), 0);
//! ```
//!
//! ## Limits
//!
//! - Listeners are synchronous closures (`Fn`, not `FnMut`); use interior
//!   mutability (`Mutex`, atomics) to change captured state.
//! - There are no global listeners and no async delivery. Every listener
//!   registered for an event type is called; there is no filtering by
//!   subscriber.
//! - `subscribe`, `unsubscribe`, `publish` and `clear` take `&mut self`.
//!   Calling a bus from inside its own listener needs external synchronization
//!   and is not supported in 0.1.
#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

/// Process-wide source of subscription ids, so ids from different buses never
/// collide and an id from one bus is always unknown to another bus.
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// Identifier returned by [`EventBus::subscribe`], used to unsubscribe.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SubscriptionId(u64);

/// A listener with its concrete event type erased behind `Any`.
struct Listener<E: 'static> {
    callback: Box<dyn Fn(&E) + Send + Sync>,
}

/// One queued listener: its subscription id and the type-erased callback.
struct Entry {
    id: SubscriptionId,
    listener: Box<dyn Any + Send + Sync>,
}

/// Typed publish/subscribe event bus.
#[derive(Default)]
pub struct EventBus {
    listeners: HashMap<TypeId, Vec<Entry>>,
}

impl EventBus {
    /// Create an empty bus.
    pub fn new() -> EventBus {
        EventBus::default()
    }

    /// Register `listener` for events of type `E` and return its id.
    ///
    /// Listeners for the same event type are called in registration order.
    /// A new listener is always appended after existing ones for that type.
    ///
    /// ```
    /// # use wisper::EventBus;
    /// let mut bus = EventBus::new();
    /// let id = bus.subscribe(|event: &u32| assert_eq!(*event, 7));
    /// assert_eq!(bus.publish(&7u32), 1);
    /// assert!(bus.unsubscribe(id));
    /// ```
    pub fn subscribe<E: 'static>(
        &mut self,
        listener: impl Fn(&E) + Send + Sync + 'static,
    ) -> SubscriptionId {
        let id = SubscriptionId(NEXT_ID.fetch_add(1, Ordering::Relaxed));
        let typed = Listener::<E> {
            callback: Box::new(listener),
        };
        self.listeners
            .entry(TypeId::of::<E>())
            .or_default()
            .push(Entry {
                id,
                listener: Box::new(typed),
            });
        id
    }

    /// Remove the listener with `id`.
    ///
    /// Returns `true` when a listener was removed and `false` when the id is
    /// unknown or was already unsubscribed.
    pub fn unsubscribe(&mut self, id: SubscriptionId) -> bool {
        let mut found = false;
        for queue in self.listeners.values_mut() {
            if let Some(position) = queue.iter().position(|entry| entry.id == id) {
                queue.remove(position);
                found = true;
                break;
            }
        }
        self.listeners.retain(|_, queue| !queue.is_empty());
        found
    }

    /// Publish `event` to every listener registered for type `E`.
    ///
    /// Listeners run in registration order. Returns the number of listeners
    /// that were called (`0` when none are registered for `E`). If a listener
    /// panics, the panic unwinds out of this call, later listeners are not
    /// called, and all subscriptions remain registered.
    pub fn publish<E: 'static>(&mut self, event: &E) -> usize {
        let Some(queue) = self.listeners.get(&TypeId::of::<E>()) else {
            return 0;
        };
        let mut called = 0;
        for entry in queue {
            if let Some(listener) = entry.listener.downcast_ref::<Listener<E>>() {
                (listener.callback)(event);
                called += 1;
            }
        }
        called
    }

    /// Number of listeners registered for event type `E`.
    pub fn listener_count<E: 'static>(&self) -> usize {
        self.listeners.get(&TypeId::of::<E>()).map_or(0, Vec::len)
    }

    /// Total number of listeners across every event type.
    pub fn total_listeners(&self) -> usize {
        self.listeners.values().map(Vec::len).sum()
    }

    /// Remove every listener. Subscription ids are never reused afterwards.
    pub fn clear(&mut self) {
        self.listeners.clear();
    }
}
