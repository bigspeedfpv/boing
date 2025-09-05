/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

use anyhow::{Result, bail};
use clap::Parser;
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream, tcp::OwnedWriteHalf},
};
use tracing::debug;
use tracing_subscriber::{EnvFilter, prelude::*};

mod message;

#[derive(Parser, Debug)]
#[command(version)]
struct Args {
    #[arg(short, long, default_value_t = 6667)]
    port: u16,
    /// The server to proxy.
    host: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::registry()
        .with(EnvFilter::from_default_env())
        .with(tracing_subscriber::fmt::layer())
        .init();

    let args = Args::parse();

    let client_listener = TcpListener::bind("127.0.0.1:6667").await?;
    let client_conn = client_listener.accept().await?.0;
    let (client_read, client_write) = client_conn.into_split();
    let mut client_read = BufReader::new(client_read);

    let server_conn = TcpStream::connect(args.host).await?;
    let (server_read, server_write) = server_conn.into_split();
    let mut server_read = BufReader::new(server_read);

    tokio::spawn(async move {
        clientbound_task(&mut server_read, client_write)
            .await
            .unwrap();
    });

    tokio::spawn(async move {
        serverbound_task(&mut client_read, server_write).await;
    });

    tokio::signal::ctrl_c().await?;
    Ok(())
}

async fn clientbound_task(
    server_read: &mut (impl AsyncBufRead + Unpin),
    mut client_write: OwnedWriteHalf,
) -> Result<()> {
    let mut buf = Vec::new();
    loop {
        let read = server_read.read_until(b'\n', &mut buf).await?;
        if read == 0 {
            bail!("EOF");
        }

        let line = String::from_utf8_lossy(&buf);
        let line = line.trim_end_matches("\r\n");

        debug!("SERVER->CLIENT: {}", line);
        client_write.write(&buf).await?;
        buf.clear();
    }
}

async fn serverbound_task(
    client_read: &mut (impl AsyncBufRead + Unpin),
    mut server_write: OwnedWriteHalf,
) -> Result<()> {
    let mut buf = Vec::new();
    loop {
        let read = client_read.read_until(b'\n', &mut buf).await?;
        if read == 0 {
            bail!("EOF from client");
        }

        let line = String::from_utf8_lossy(&buf);
        let line = line.trim_end_matches("\r\n");

        debug!("CLIENT->SERVER: {}", line);

        server_write.write(&buf).await?;
        buf.clear();
    }
}

async fn read_msg(read: &mut (impl AsyncBufRead + Unpin)) -> Result<()> {
    let mut buf = String::new();
    read.read_line(&mut buf).await?;
    debug!("{buf}");
    debug!("{:?}", message::parse(&buf)?);

    Ok(())
}
