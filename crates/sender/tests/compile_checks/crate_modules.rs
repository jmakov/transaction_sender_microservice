/// Give doctests the same crate-level access as a worker calling a sibling module.
/// Importing only the public library could make a negative example fail at the
/// module boundary before it exercises the restricted constructor or method.
#[path = "../../src"]
mod sender {
    pub(crate) mod api;
    pub(crate) mod config;
    pub(crate) mod model;
    pub(crate) mod rpc;
    pub(crate) mod store;
    pub(crate) mod worker;
}
use sender::{api, config, model, rpc, store, worker};
