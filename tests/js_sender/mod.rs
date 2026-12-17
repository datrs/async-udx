//! A Node.js process that sends data over the JS implementation of UDX. Needs Node.js and npm. The
//! first run installs `tests/js`'s packages.

// Each test file uses a part of this.
#![allow(dead_code)]

use std::{
    io::{BufRead, BufReader, Lines},
    path::Path,
    process::{Child, ChildStdout, Command, Stdio},
    sync::Once,
};

/// Different for every byte nearby, so that missing or extra ones show. What `send.js` sends.
pub fn contents(length: usize) -> Vec<u8> {
    (0..length).map(|index| (index % 251) as u8).collect()
}

/// What JS says about its side, once everything it sent is acked.
#[derive(Debug)]
pub struct JsStats {
    pub packet_size: usize,
    pub retransmits: usize,
    pub timeouts: usize,
}

/// Stops Node.js when dropped, so also when a test fails.
pub struct JsSender {
    node: Child,
    output: Lines<BufReader<ChildStdout>>,
    pub port: u16,
}

impl JsSender {
    /// Send `byte_count` bytes of [`contents`] from stream 1 to stream 1 on `destination_port`.
    pub fn start(destination_port: u16, byte_count: usize) -> Self {
        static INSTALL: Once = Once::new();
        let js_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/js");
        INSTALL.call_once(|| {
            if !js_dir.join("node_modules/udx-native").exists() {
                let npm = Command::new("npm")
                    .arg("install")
                    .current_dir(&js_dir)
                    .status()
                    .expect("could not run npm");
                assert!(npm.success(), "npm install failed");
            }
        });
        let mut node = Command::new("node")
            .arg("send.js")
            .arg(destination_port.to_string())
            .arg(byte_count.to_string())
            .current_dir(&js_dir)
            .stdout(Stdio::piped())
            .spawn()
            .expect("could not run node");
        let output = BufReader::new(node.stdout.take().unwrap()).lines();
        let mut sender = Self {
            node,
            output,
            port: 0,
        };
        sender.port = sender.next_number().try_into().unwrap();
        sender
    }

    pub fn stats_when_done(&mut self) -> JsStats {
        JsStats {
            packet_size: self.next_number(),
            retransmits: self.next_number(),
            timeouts: self.next_number(),
        }
    }

    fn next_number(&mut self) -> usize {
        let line = self.output.next().expect("node stopped").unwrap();
        line.parse().unwrap()
    }
}

impl Drop for JsSender {
    fn drop(&mut self) {
        let _ = self.node.kill();
        let _ = self.node.wait();
    }
}
