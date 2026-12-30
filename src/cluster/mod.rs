//! Cluster control: layout, direct TB5 RDMA + relay peer fetch, Mover, SwitchController, Watchdog, IdleSleep.
pub mod admission;
pub mod internal;
pub mod layout;
pub mod lease;
pub mod mover;
pub mod peer_fetch;
pub mod rdma_topology;
pub mod sleep;
pub mod switcher;
pub mod watchdog;
