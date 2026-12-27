// SPDX-License-Identifier: MIT OR Apache-2.0
//! Stage the private packet codecs without exposing a new library API.
//! The fixture exercises the engine over an in-memory Transport. It does
//! not compile the platform socket adapters, simulator or socket tests.
use std::{env, fs, path::PathBuf};

fn source(name: &str) -> String {
    let input = format!("../soft-rdma-net/src/{name}.rs");
    println!("cargo:rerun-if-changed={input}");
    fs::read_to_string(input).unwrap().replace("\r\n", "\n")
}

fn main() {
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let lib = source("lib");
    let limit = lib
        .lines()
        .find(|s| s.starts_with("pub const MAX_PAYLOAD:"))
        .expect("SRD1 limit");
    fs::write(out.join("limit.rs"), limit).unwrap();
    for (input, file) in [
        ("shm", "ring"),
        ("wire", "srd1"),
        ("v2/congestion", "congestion"),
        ("v2/metrics", "metrics"),
        ("v2/wire", "wire"),
        ("v2/protocol", "protocol"),
    ] {
        let text = if input == "shm" {
            let path = "../soft-rdma-shm/src/ring.rs";
            println!("cargo:rerun-if-changed={path}");
            fs::read_to_string(path).unwrap().replace("\r\n", "\n")
        } else {
            source(input)
        };
        let (implementation, _) = text
            .split_once("\n#[cfg(test)]\nmod tests {")
            .expect("locate the upstream test module");
        fs::write(out.join(format!("{file}.rs")), implementation).unwrap();
    }
    fs::write(out.join("client.rs"), source("v2/client")).unwrap();
    // Keep the production declarations, constants and helper functions.
    // The two local modules include their originals before any test code.
    let text = source("v2/mod");
    let declarations = text
        .lines()
        .filter(|s| !s.starts_with("//!"))
        .filter(|s| {
            !matches!(
                *s,
                "mod client;"
                    | "mod protocol;"
                    | "mod transport;"
                    | "pub mod simulation;"
                    | "pub use transport::Stream;"
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    fs::write(out.join("v2.rs"), declarations).unwrap();
}
