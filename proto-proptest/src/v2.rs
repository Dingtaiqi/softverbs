// SPDX-License-Identifier: MIT OR Apache-2.0
//! Run the production lanes and server over local in-memory transports.
include!(concat!(env!("OUT_DIR"), "/v2.rs"));

mod client {
    include!(concat!(env!("OUT_DIR"), "/client.rs"));
}
pub(crate) mod protocol {
    include!(concat!(env!("OUT_DIR"), "/protocol.rs"));
    pub(crate) mod contracts {
        include!("srd2.rs");
    }
}
