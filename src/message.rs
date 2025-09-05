/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use anyhow::{Context, Result};
use tracing::debug;

#[derive(Debug, Clone)]
pub struct Message {
    source: Option<String>,
    command: Command,
}

#[derive(Debug, Clone)]
pub enum Command {
    Unknown(String, String),
}

pub fn parse(msg: &str) -> Result<Message> {
    let (source, msg) = match msg.starts_with(':') {
        false => (None, msg),
        true => {
            let (source, msg) = msg
                .split_once(" ")
                .context("malformed source (no trailing space)")?;
            (Some(String::from(&source[1..])), msg)
        }
    };

    let (command, msg) = msg.split_once(' ').unwrap_or((msg, &""));
    debug!("got command {command}");

    let command = {
        use Command::*;
        match command {
            _ => Unknown(command.to_string(), msg.to_string()),
        }
    };

    Ok(Message { source, command })
}
