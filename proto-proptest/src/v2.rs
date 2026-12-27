// SPDX-License-Identifier: MIT OR Apache-2.0
//! Include the unmodified protocol and client entry points. Socket and
//! worker entry points stay private and unused in this executable.
include!(concat!(env!("OUT_DIR"), "/v2.rs"));

mod client {
    include!(concat!(env!("OUT_DIR"), "/client.rs"));
    pub(super) fn encode_checked(memory: &Registry, wr: WorkRequest, segments: &[Sge]) -> Vec<u8> {
        encode(memory, wr, segments).unwrap()
    }
}
#[path = "srd2.rs"]
pub(crate) mod protocol;
