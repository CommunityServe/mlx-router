//! mlx-router v2 library crate: shared contracts, proxy, sticky router, telemetry, display, and cluster control.

pub mod agent;
pub mod cluster;
pub mod config;
pub mod display;
pub mod feed;
pub mod hw;
pub mod keys;
pub mod proxy;
pub mod router;
pub mod sampler;
pub mod server;
pub mod sidecar;
pub mod solver;
pub mod stats;
pub mod types;
pub mod util;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
