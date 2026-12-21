// Compile the real modules as siblings of the doctest. Importing the public library
// would only check that external callers cannot name its private modules.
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
