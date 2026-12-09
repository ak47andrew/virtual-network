#![feature(unix_socket_peek)]
use std::{
    fs,
    io::{self, ErrorKind, Read, Write},
    os::unix::net::{UnixListener, UnixStream},
};

use crate::PeerConnection::{Connected, Disconnected, NotConnected, Waiting};

// State during the program: NotConnected -(connect)> Waiting/Connected -> Disconnected -(connect)> Waiting/Connected -> ...
pub enum PeerConnection {
    NotConnected,          // Was never connected
    Disconnected,          // Was connected but peer disconnected
    Connected(UnixStream), // Actively connected to peer
    Waiting(UnixListener), // Waiting for peer to connect
}

#[derive(Debug)]
struct Frame {
    payload_size: u16,
    frame_number: u8,
    payload: Vec<u8>,
}

// TODO: move to blocking

impl Frame {
    pub fn create_empty(payload_size: u16, frame_number: u8) -> Self {
        Self {
            payload_size,
            frame_number,
            payload: vec![0u8; payload_size as usize],
        }
    }

    pub fn from_payload(frame_number: u8, payload: &[u8]) -> Self {
        assert!(payload.len() < u16::MAX as usize);
        Self {
            payload_size: payload.len() as u16,
            frame_number,
            payload: payload.to_vec(),
        }
    }

    pub fn recv(stream: &mut impl io::Read) -> Result<Self, String> {
        let payload_size = u16::from_be_bytes(Frame::_recv::<2>(stream)?);
        let frame_number = Frame::_recv::<1>(stream)?[0];
        let payload = Frame::_recv_vec(stream, payload_size as usize)?;

        Ok(Self {
            payload_size,
            frame_number,
            payload,
        })
    }

    fn _recv_into(stream: &mut impl io::Read, buff: &mut [u8]) -> Result<(), String> {
        match stream.read(buff) {
            Ok(0) => Err(String::from("Peer closed the connection")),
            Ok(n) => {
                if n != buff.len() {
                    Err(String::from("partial read"))
                } else {
                    Ok(())
                }
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => Err(String::from("No data")),
            Err(e) => Err(format!("Unknown error: {}", e)),
        }
    }

    fn _recv<const N: usize>(stream: &mut impl io::Read) -> Result<[u8; N], String> {
        let mut buff = [0u8; N];
        Self::_recv_into(stream, &mut buff)?;
        Ok(buff)
    }

    fn _recv_vec(stream: &mut impl io::Read, len: usize) -> Result<Vec<u8>, String> {
        let mut buff = vec![0u8; len];
        Self::_recv_into(stream, &mut buff)?;
        Ok(buff)
    }

    pub fn send(&self, stream: &mut impl io::Write) {
        let mut out = vec![];

        out.extend(self.payload_size.to_be_bytes());
        out.push(self.frame_number);
        out.extend(&self.payload);

        stream.write_all(&out).unwrap();
    }
}

fn main() {
    let mut peer_conn = PeerConnection::NotConnected;
    // Terminal
    loop {
        let (cmd, args) = parse_command(read_line(">>>"));
        update_peer_connection(&mut peer_conn);
        match cmd.as_str() {
            "test" => {
                println!("{}", args.len())
            }
            "echo" => {
                println!("{}", args.join(" "));
            }
            "exit" => break,
            "connect" => {
                if args.len() != 1 {
                    println!("Usage: connect <id>");
                    continue;
                }
                peer_conn = create_unix_stream(&args[0]);
                match peer_conn {
                    Connected(_) => println!("Successfully connected to the peer!"),
                    Waiting(_) => println!("Connected to the socket, waiting for peer..."),
                    _ => unreachable!(),
                }
            }
            "status" => match peer_conn {
                NotConnected => {
                    println!("Not connected. Use `connect <id>` to initialise connection")
                }
                Disconnected => {
                    println!("Peer disconnected. Use `connect <id>` to initialise connection")
                }
                Connected(_) => println!("Connection with the peer active"),
                Waiting(_) => println!("Locked and loaded! Waiting for peer to connect"),
            },
            "send" => {
                if args.len() == 0 {
                    println!("Nothing to send. Usage: `send <message>`");
                    continue;
                }
                let msg = args.join(" ") + "\n";
                let stream = match &mut peer_conn {
                    NotConnected => {
                        println!("Not connected. Use `connect <id>` to initialise connection");
                        continue;
                    }
                    Disconnected => {
                        println!("Peer disconnected. Use `connect <id>` to initialise connection");
                        continue;
                    }
                    Waiting(_) => {
                        println!("Can't send data yet, still waiting for peer to connect");
                        continue;
                    }
                    Connected(stream) => stream,
                };

                let frame = Frame::from_payload(0, &msg.into_bytes());

                stream.set_nonblocking(false).unwrap();
                frame.send(stream);
                stream.flush().unwrap();
                stream.set_nonblocking(true).unwrap();
            }
            "recv" => {
                let stream = match &mut peer_conn {
                    NotConnected => {
                        println!("Not connected. Use `connect <id>` to initialise connection");
                        continue;
                    }
                    Disconnected => {
                        println!("Peer disconnected. Use `connect <id>` to initialise connection");
                        continue;
                    }
                    Waiting(_) => {
                        println!("No stream to receive from, still waiting for peer to connect");
                        continue;
                    }
                    Connected(stream) => stream,
                };

                match Frame::recv(stream) {
                    Ok(f) => println!("Frame: {:?}", f),
                    Err(e) => println!("Error: {}", e),
                }
            }
            line => {
                println!("Command \"{}\" not found", line)
            }
        }
    }
}

fn read_line(prompt: &str) -> String {
    print!("{} ", prompt);
    io::stdout().flush().unwrap();
    let mut str = String::new();
    io::stdin().read_line(&mut str).unwrap();
    str.trim().to_string()
}

fn parse_command(line: String) -> (String, Vec<String>) {
    let s = line.split(' ').collect::<Vec<&str>>();
    let name = s[0].to_string();
    let args = s
        .iter()
        .skip(1)
        .filter(|x| !x.is_empty())
        .map(|x| x.to_string())
        .collect();

    (name, args)
}

fn create_unix_stream(id: &str) -> PeerConnection {
    let path = "/tmp/net_conn_".to_string() + id;
    match UnixStream::connect(path.clone()) {
        Ok(stream) => PeerConnection::Connected(stream),
        Err(e) => {
            match e.kind() {
                ErrorKind::ConnectionRefused => {
                    let _ = fs::remove_file(path.clone());
                }
                ErrorKind::NotFound => {}
                _ => panic!("Unkown error: {}", e),
            }

            let listener = UnixListener::bind(path).unwrap();
            listener.set_nonblocking(true).unwrap();
            PeerConnection::Waiting(listener)
        }
    }
}

fn update_peer_connection(conn: &mut PeerConnection) {
    match conn {
        PeerConnection::Connected(stream) => {
            stream.set_nonblocking(true).unwrap();
            let mut buff = [0; 1];
            match stream.peek(&mut buff) {
                Ok(0) => {
                    *conn = PeerConnection::Disconnected;
                }
                Err(e) if e.kind() != ErrorKind::WouldBlock => {
                    panic!("Unknown error: {}", e)
                }
                _ => {} // So there's either a data to be pulled or we're waiting or whatever. Anyway, not a critical error and not a disconnected stream
            }
        }
        PeerConnection::Waiting(listener) => {
            // This is where things get interesing~
            match listener.accept() {
                Ok((stream, _)) => *conn = PeerConnection::Connected(stream),
                Err(e) => {
                    if e.kind() != ErrorKind::WouldBlock {
                        panic!("Unknown error: {}", e);
                    }
                }
            }
        }
        PeerConnection::NotConnected => {} // Not our job lol. Go do something with it first, bitch
        PeerConnection::Disconnected => {} // Ohh, your peer dumped you? Cry me a river
    }
}
