use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;

enum Message {
    Connected {
        author: Arc<TcpStream>,
    },
    Disconnected {
        author: Arc<TcpStream>,
    },
    Data {
        author: Arc<TcpStream>,
        bytes: Vec<u8>,
    },
}

struct Client {
    conn: Arc<TcpStream>,
}

fn server(rx: Receiver<Message>) -> Result<(), ()> {
    let mut clients = HashMap::new();
    loop {
        if let Ok(r) = rx.recv() {
            match r {
                Message::Connected { author } => {
                    let addr = author
                        .peer_addr()
                        .map_err(|err| eprintln!("to have a peer addr: {err}"))?;

                    clients.insert(
                        addr,
                        Client {
                            conn: author.clone(),
                        },
                    );

                    println!("{addr} connected!!");
                    dbg!(clients.len());
                }
                Message::Disconnected { author } => {
                    let addr = author.peer_addr().unwrap();
                    clients.remove(&addr);
                    println!("{addr} disconnected");
                }
                Message::Data { author, bytes } => {
                    let author_addr = author.peer_addr().expect("to have a peer addr");
                    for (addr, cl) in clients.iter() {
                        if *addr != author_addr {
                            // println!(
                            //     "me {}, other gym{}",
                            //     author_addr,
                            //     cl.conn.peer_addr().unwrap()
                            // );
                            let _ = cl.conn.as_ref().write(&bytes);
                        }
                    }
                }
            }
        }
    }
}

fn client(author: Arc<TcpStream>, tx: Sender<Message>) -> Result<(), ()> {
    let _ = (tx)
        .send(Message::Connected {
            author: author.clone(),
        })
        .map_err(|err| eprint!("{err}"))?;

    let mut buff = Vec::new();
    buff.resize(64, 0);
    loop {
        let n = author.as_ref().read(&mut buff).map_err(|err| {
            let _ = tx
                .send(Message::Disconnected {
                    author: author.clone(),
                })
                .map_err(|err| eprint!("ERROR: disconnecting: {err}"));

            println!("ERROR: can't read into buffer: {err}")
        })?;

        if n==0{
            break;
        }

        tx.send(Message::Data {
            author: author.clone(),
            bytes: buff[..n].to_vec(),
        })
        .map_err(|err| eprint!("ERROR: failed sending message: {err}"))?;
    }
    Ok(())
}
fn main() -> Result<(), ()> {
    let address = "127.0.0.1:6969";
    let ln = TcpListener::bind(address)
        .map_err(|err| eprintln!("ERROR: couldn't bind to {address}: {err}"))?;

    let (tx, rx) = mpsc::channel();

    thread::spawn(|| server(rx));

    for stream in ln.incoming() {
        match stream {
            Ok(stream) => {
                let tx = tx.clone();
                thread::spawn(|| client(stream.into(), tx));
            }
            Err(err) => eprintln!("{err}"),
        }
    }

    Ok(())
}
