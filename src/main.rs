use std::fmt::format;
use std::ops::Deref;

use lava_torrent::torrent::v1::Torrent;
use serde::{Serialize, Deserialize};
use serde_bytes::ByteBuf;
use reqwest::{Client, Error, Response};
use tokio;
use tokio::io::{AsyncWriteExt, AsyncReadExt};
use tokio::net::TcpStream;
use sha1::{Sha1, Digest};


  struct TorrentInfo {
        announce: String,
        info:  String,
    }

#[derive(Debug, Deserialize)] // this struct is used to deserialize the tracker response from the tracker(its basically the response we get when we send a request to the tracker with the announce url and other parameters)
struct TrackerResponse {
    pub complete: i64,
    pub incomplete: i64,
    pub interval: i64,
    pub peers: Vec<Peer>,
}

#[derive(Debug, Deserialize)] // this struct is used to deserialize the peer information from the tracker response
struct Peer {
    pub ip: String,
    pub port: i64,
    #[serde(rename = "peer id")]
    pub peer_id: ByteBuf,
}


struct BittorrentPeer{
    ip: String,
    port: i64,
    peer_id: ByteBuf,
    info_hash: String,
    timeout: i64,
    socket: Option<TcpStream>,
    choked: bool,
    interested: bool,
    peer_choking: bool,
    peer_interested: bool,
    peer_bitfield: Option<Vec<u8>>
}
impl BittorrentPeer {
        fn new(ip: String, port: i64, peer_id: ByteBuf, info_hash: String) -> Self {
            BittorrentPeer {
                ip,
                port,
                peer_id,
                info_hash,
                timeout: 5,
                socket: None,
                choked: true,
                interested: false,
                peer_choking: true,
                peer_interested: false,
                peer_bitfield: None
            }
        }

        async fn connect(&mut self) -> Result<bool, String> {
            let new_address = format!("{}:{}", self.ip, self.port);
            if let Ok(connection) = TcpStream::connect(&new_address).await {
                self.socket = Some(connection);
                Ok(true)
            }else {
                Err(format!("Failed to connect to {}:{}", self.ip, self.port))
            }
            
        }

      async fn handshake(&mut self, info_hash: &[u8], peer_id: &[u8]) -> Result<(), String> {
    let stream: &mut TcpStream = self.socket.as_mut().ok_or("No connection".to_string())?;

    // build the 68 byte handshake message
    let mut msg = Vec::new();
    msg.push(19u8);                  
    msg.extend_from_slice(b"BitTorrent protocol"); 
    msg.extend_from_slice(&[0u8; 8]);           
    msg.extend_from_slice(info_hash);           
    msg.extend_from_slice(peer_id);             
                                                

    // send it
    stream.write_all(&msg).await.map_err(|e| e.to_string())?;

    
    let mut response = [0u8; 68];
    stream.read_exact(&mut response).await.map_err(|e| e.to_string())?;

    
    if &response[28..48] != info_hash {
        return Err("Info hash mismatch".to_string());
    }

    println!("Handshake successful with {}:{}", self.ip, self.port);
    Ok(())
}


async fn interested(&mut self) -> Result<(), String> {
    let stream: &mut TcpStream = self.socket.as_mut().ok_or("No connection".to_string())?;

    // build the interested message
    let msg = [0u8, 0u8, 0u8, 1u8, 2u8]; // length prefix + message ID for interested

    // send it
    stream.write_all(&msg).await.map_err(|e| e.to_string())?;
    self.interested = true;
    println!("Sent interested message to {}:{}", self.ip, self.port);
    Ok(())

}
async fn wait_for_unchoke(&mut self) -> Result<(), String> {
    let stream: &mut TcpStream = self.socket.as_mut().ok_or("No connection".to_string())?;

    loop {
        // read 4 byte length prefix
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await.map_err(|e| e.to_string())?;
        let len = u32::from_be_bytes(len_buf); //  convert to u32

        // keepalive message — length is 0, ignore and keep waiting
        if len == 0 { continue; }

        // read message id
        let mut id_buf = [0u8; 1];
        stream.read_exact(&mut id_buf).await.map_err(|e| e.to_string())?;

        match id_buf[0] {
            1 => {  // unchoke
                self.peer_choking = false;
                println!("Unchoked by {}:{}", self.ip, self.port);
                return Ok(());
            }
            0 => println!("Got choke"),       // choke
            4 => println!("Got have"),        // have
            5 => println!("Got bitfield"),    // bitfield
            _ => println!("Got message id: {}", id_buf[0]),
        }
    }
}

async fn request_piece(&mut self, index: u32, begin: u32, length: u32) -> Result<(), String> {
    let stream: &mut TcpStream = self.socket.as_mut().ok_or("No connection".to_string())?;

    if self.peer_choking {
        return Err("Peer is still choking us".to_string());
    }

    let mut msg = Vec::new();
    msg.extend_from_slice(&[0u8, 0u8, 0u8, 13u8]); // length = 13
    msg.push(6u8);                                   // message id = request
    msg.extend_from_slice(&index.to_be_bytes());     // piece index
    msg.extend_from_slice(&begin.to_be_bytes());     // begin offset
    msg.extend_from_slice(&length.to_be_bytes());    // block length

    stream.write_all(&msg).await.map_err(|e| e.to_string())?;
    println!("Requested piece {} from {}:{}", index, self.ip, self.port);
    Ok(())
}


async fn receive_piece(&mut self) -> Result<Vec<u8>, String> {
    let stream: &mut TcpStream = self.socket.as_mut().ok_or("No connection".to_string())?;

    // read 4 byte length prefix
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await.map_err(|e| e.to_string())?;
    let len = u32::from_be_bytes(len_buf) as usize;

    // read message id
    let mut id_buf = [0u8; 1];
    stream.read_exact(&mut id_buf).await.map_err(|e| e.to_string())?;

    if id_buf[0] != 7 {  // 7 = piece message
        return Err(format!("Expected piece message, got {}", id_buf[0]));
    }

    // read piece index and begin offset (8 bytes)
    let mut header = [0u8; 8];
    stream.read_exact(&mut header).await.map_err(|e| e.to_string())?;

    // read actual block data
    let data_len = len - 9; // subtract 1 (id) + 8 (header)
    let mut data = vec![0u8; data_len];
    stream.read_exact(&mut data).await.map_err(|e| e.to_string())?;

    println!("Received piece data {} bytes", data.len());
    Ok(data)
}


fn verify_piece(&self, piece_index: usize, data: &[u8], pieces: &[u8]) -> Result<(), String> {
    let start = piece_index * 20;
    let end = start + 20;
    let expected_hash = &pieces[start..end];

    let mut hasher = Sha1::new();
    hasher.update(data);
    let actual_hash = hasher.finalize();

    if actual_hash.as_slice() != expected_hash {
        return Err(format!("Piece {} failed SHA1 verification", piece_index));
    }

    println!("Piece {} verified", piece_index);
    Ok(())
}

fn save_piece(piece_index: usize, data: &[u8]) -> Result<(), String> {
    use std::fs::{OpenOptions, create_dir_all};
    use std::io::{Write, Seek};

    // create the folder if it doesn't exist
    create_dir_all("Torrent-Downloads").map_err(|e| e.to_string())?;

    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .open("Torrent-Downloads/ubuntu-24.04.4-desktop-amd64.iso")
        .map_err(|e| e.to_string())?;

    // seek to the right position
    file.seek(std::io::SeekFrom::Start((piece_index * 16384) as u64))
        .map_err(|e| e.to_string())?;

    file.write_all(data).map_err(|e| e.to_string())?;
    println!("Saved piece {} to Torrent-Downloads/", piece_index);
    Ok(())
}


       }
    

    //peer functions enable downloading unto device



#[tokio::main]
async fn main() {
let peer_id = "-RS0001-123456789012";

if let Ok(torrent_file) = Torrent::read_from_file("ubuntu-24.04.4-desktop-amd64.iso.torrent") {
    let announce_url = decode_torrent_file(&torrent_file);
    println!("Announce URL: {:?}", announce_url.announce);
    println!("Info Hash: {:?}", announce_url.info);
 
    let base_url = format!("{}?info_hash={}&peer_id={}&port={}&uploaded={}&downloaded={}&left={}&event={}", announce_url.announce, announce_url.info, peer_id, 6881, 0, 0, 0, "started");
    let response = send_request(base_url).await;
    let res = response.bytes().await.unwrap();
    let tracker_response: TrackerResponse = serde_bencode::from_bytes(&res).unwrap();


println!("Seeders: {}", tracker_response.complete);
println!("Leechers: {}", tracker_response.incomplete);

for peer in tracker_response.peers {
    println!("Peer: {}", peer.ip);
   
}

} else {
    println!("Failed to read torrent file.");
}

}


fn decode_torrent_file(torrent: &Torrent) -> TorrentInfo  {

    let announce = torrent.announce.clone().expect("STRING NOT PROVIDED IN TORRENT FILE");
    let info_hash = torrent.info_hash();
    let info_hash_encoded = url_encode_bytes(&hex_to_bytes(&info_hash));

    TorrentInfo {
        announce: announce,
        info: info_hash_encoded,
    }

}

async fn send_request(url: String)-> Response {
 let client  = Client::new();
 let response  = client.get(url).send().await.expect("Failed to send request");
response
}

fn hex_to_bytes(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

fn url_encode_bytes(bytes: &[u8]) -> String {
    bytes.iter()
        .map(|b| format!("%{:02x}", b))
        .collect()
}
