//! Native segment scheduling retains public items across recognition connections.
#[path = "native/input.rs"]
mod input;
#[path = "native/scheduler.rs"]
mod scheduler;
#[path = "native/turns.rs"]
mod turns;

pub use input::NativeInput;
pub use scheduler::{NativeCommand, NativeObservation, NativeScheduler};
