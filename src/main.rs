use clap::Parser;
use futures::StreamExt;
use libp2p::{
    swarm::{NetworkBehaviour, SwarmEvent},
    core::{upgrade, transport::Transport},
    floodsub::{Floodsub, FloodsubEvent, Topic},
    identity, 
    mdns,
    noise,
    PeerId, 
    tcp,
    yamux,
    autonat,  // For NAT traversal
    identify, // For protocol negotiation and identifying peers
    relay,    // For relay functionality
};
use serde::{Deserialize, Serialize};
use std::error::Error;
use tokio::{io::{self, AsyncBufReadExt}, select};
use tracing_subscriber::FmtSubscriber;

// Module imports
mod channel;
mod discovery;
mod message;
mod node;

// Command line arguments
#[derive(Parser, Debug)]
struct Args {
    #[clap(long, default_value = "general")]
    channel: String,
    
    #[clap(short, long)]
    username: Option<String>,
}

// Chat message structure
#[derive(Serialize, Deserialize, Debug, Clone)]
struct ChatMessage {
    sender: String,
    channel: String,
    message: String,
    timestamp: i64,
}

// Separate struct for chat context
struct ChatContext {
    response_sender: tokio::sync::mpsc::UnboundedSender<ChatMessage>,
}

// Define our network behavior without the sender
#[derive(NetworkBehaviour)]
#[behaviour(out_event = "ChatEvent")]
struct ChatBehaviour {
    floodsub: Floodsub,
    mdns: mdns::tokio::Behaviour,
    identify: identify::Behaviour,
    autonat: autonat::Behaviour,
    relay: relay::Behaviour,
    // No response_sender field here
}

// Define an enum for the events our behavior will emit
#[derive(Debug)]
enum ChatEvent {
    Floodsub(FloodsubEvent),
    Mdns(mdns::Event),
    Identify(identify::Event),
    AutoNat(autonat::Event),
    Relay(relay::Event),
}

impl From<FloodsubEvent> for ChatEvent {
    fn from(event: FloodsubEvent) -> Self {
        ChatEvent::Floodsub(event)
    }
}

impl From<mdns::Event> for ChatEvent {
    fn from(event: mdns::Event) -> Self {
        ChatEvent::Mdns(event)
    }
}

impl From<identify::Event> for ChatEvent {
    fn from(event: identify::Event) -> Self {
        ChatEvent::Identify(event)
    }
}

impl From<autonat::Event> for ChatEvent {
    fn from(event: autonat::Event) -> Self {
        ChatEvent::AutoNat(event)
    }
}

impl From<relay::Event> for ChatEvent {
    fn from(event: relay::Event) -> Self {
        ChatEvent::Relay(event)
    }
}

// Update message handler to take context separately
fn handle_floodsub_message(
    event: FloodsubEvent,
    ctx: &ChatContext,
) {
    if let FloodsubEvent::Message(message) = event {
        if let Ok(chat_message) = serde_json::from_slice::<ChatMessage>(&message.data) {
            let _ = ctx.response_sender.send(chat_message);
        }
    }
}

// Process MDNS discovery events
fn handle_mdns_event(
    event: mdns::Event,
    floodsub: &mut Floodsub,
) {
    match event {
        mdns::Event::Discovered(peers) => {
            for (peer_id, _addr) in peers {
                floodsub.add_node_to_partial_view(peer_id);
            }
        }
        mdns::Event::Expired(peers) => {
            for (peer_id, _addr) in peers {
                floodsub.remove_node_from_partial_view(&peer_id);
            }
        }
    }
}

// Handler for identify events
fn handle_identify_event(
    event: identify::Event,
    swarm: &mut libp2p::Swarm<ChatBehaviour>,
) {
    match event {
        identify::Event::Received { peer_id, info, connection_id: _ } => {
            println!("Identified peer {}: {:?}", peer_id, info);
            
            // If the peer advertises external addresses, log them
            for addr in info.listen_addrs {
                println!("Discovered address {} from {}", addr, peer_id);
                // Add external addresses based on known patterns for public addresses
                if !addr.to_string().contains("/ip4/127.0.0.1/") && 
                   !addr.to_string().contains("/ip4/192.168.") && 
                   !addr.to_string().contains("/ip4/10.") {
                    println!("Adding potentially public address: {}", addr);
                    swarm.add_external_address(addr);
                }
            }
        }
        identify::Event::Sent { peer_id, connection_id: _ } => {
            println!("Sent identify info to {}", peer_id);
        }
        identify::Event::Pushed { peer_id, connection_id: _, info: _ } => {
            println!("Pushed identify info to {}", peer_id);
        }
        _ => {}
    }
}

// Handler for autonat events
fn handle_autonat_event(
    event: autonat::Event,
) {
    match event {
        autonat::Event::StatusChanged { old, new } => {
            println!("NAT status changed from {:?} to {:?}", old, new);
            match new {
                autonat::NatStatus::Public(external_addr) => {
                    println!("We are publicly reachable at {}", external_addr);
                }
                autonat::NatStatus::Private => {
                    println!("We are behind a NAT and not publicly reachable");
                }
                _ => {}
            }
        }
        _ => {}
    }
}

// Handler for relay events
fn handle_relay_event(
    event: relay::Event,
) {
    // For libp2p 0.55, use simpler logging since relay events vary
    println!("Relay event: {:?}", event);
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    // Initialize the logger
    let subscriber = FmtSubscriber::builder()
        .finish();
    tracing::subscriber::set_global_default(subscriber)?;
    
    // Parse command line arguments
    let args = Args::parse();
    
    // Generate a random peer ID
    let local_key_pair = identity::Keypair::generate_ed25519();
    let local_peer_id = PeerId::from(local_key_pair.public());
    
    // Get or generate username
    let username = args.username.unwrap_or_else(|| {
        format!("anon-{}", local_peer_id.to_string()[..5].to_string())
    });
    
    // Create a channel topic
    let topic = Topic::new(args.channel.clone());
    
    // Create a transport
    let _transport = tcp::tokio::Transport::new(tcp::Config::default().nodelay(true))
        .upgrade(upgrade::Version::V1)
        .authenticate(noise::Config::new(&local_key_pair).expect("Failed to create noise config"))
        .multiplex(yamux::Config::default())
        .boxed();
    
    // Create a response channel
    let (response_sender, mut response_rcv) = tokio::sync::mpsc::unbounded_channel();
    
    // Create chat context
    let chat_context = ChatContext {
        response_sender,
    };
    
    // Create behavior without sender
    let mut behaviour = ChatBehaviour {
        floodsub: Floodsub::new(local_peer_id),
        mdns: mdns::tokio::Behaviour::new(mdns::Config::default(), local_peer_id)?,
        identify: identify::Behaviour::new(identify::Config::new(
            "/chat/1.0.0".to_string(),
            local_key_pair.public(),
        )),
        autonat: autonat::Behaviour::new(
            local_peer_id,
            autonat::Config::default(),
        ),
        relay: relay::Behaviour::new(
            local_peer_id,
            relay::Config::default(),
        ),
    };
    
    // Subscribe to the topic
    behaviour.floodsub.subscribe(topic.clone());
    
    // Build and start the swarm using the new API in libp2p 0.55
    let mut swarm = libp2p::SwarmBuilder::with_existing_identity(local_key_pair)
        .with_tokio()
        .with_tcp(
            tcp::Config::default(), 
            noise::Config::new, 
            || yamux::Config::default()  // Wrap in a closure as required by the API
        )?
        .with_behaviour(|_| behaviour)?
        .with_swarm_config(|c| c)
        .build();
    
    // Listen on all interfaces with a random port
    swarm.listen_on("/ip4/0.0.0.0/tcp/0".parse()?)?;
    
    // These are public libp2p bootstrap nodes that help with peer discovery
    for addr in [
        "/dnsaddr/bootstrap.libp2p.io/p2p/QmNnooDu7bfjPFoTZYxMNLWUQJyrVwtbZg5gBMjTezGAJN",
        "/dnsaddr/bootstrap.libp2p.io/p2p/QmQCU2EcMqAqQPR2i9bChDtGNJchTbq5TbXJJ16u19uLTa",
        "/dnsaddr/bootstrap.libp2p.io/p2p/QmbLHAnMoJPWSCR5Zhtx6BHJX9KiKNN6tpvbUcqanj75Nb",
    ] {
        match addr.parse::<libp2p::Multiaddr>() {
            Ok(addr) => {
                println!("Dialing bootstrap node: {}", addr);
                match swarm.dial(addr) {
                    Ok(_) => println!("Dialed bootstrap node successfully"),
                    Err(e) => println!("Failed to dial bootstrap node: {:?}", e),
                }
            },
            Err(err) => println!("Failed to parse bootstrap address: {:?}", err),
        }
    }
    
    // Read full lines from stdin
    let mut stdin = io::BufReader::new(io::stdin()).lines();
    let mut stdin_open = true;
    
    // Print a welcome message
    println!("P2P Chat started. Your PeerId is: {}", local_peer_id);
    println!("Connected to channel: {}", args.channel);
    println!("Your username: {}", username);
    println!("Type a message and press Enter to send it to the channel");
    
    // Main event loop
    loop {
        select! {
            line = stdin.next_line(), if stdin_open => {
                if let Ok(Some(line)) = line {
                    if line.starts_with("/quit") {
                        break;
                    }
                    
                    let chat_message = ChatMessage {
                        sender: username.clone(),
                        channel: args.channel.clone(),
                        message: line,
                        timestamp: chrono::Utc::now().timestamp(),
                    };
                    
                    let json = serde_json::to_string(&chat_message)?;
                    swarm.behaviour_mut().floodsub.publish(topic.clone(), json.clone().into_bytes());
                } else if let Ok(None) = line {
                    stdin_open = false;
                }
            },
            message = response_rcv.recv() => {
                if let Some(message) = message {
                    if message.channel == args.channel {
                        println!("[{}] {}: {}", message.channel, message.sender, message.message);
                    }
                }
            },
            event = swarm.select_next_some() => {
                match event {
                    SwarmEvent::NewListenAddr { listener_id: _, address, .. } => {
                        println!("Listening on: {}", address);
                    }
                    SwarmEvent::Behaviour(ChatEvent::Floodsub(event)) => {
                        handle_floodsub_message(event, &chat_context);
                    }
                    SwarmEvent::Behaviour(ChatEvent::Mdns(event)) => {
                        handle_mdns_event(event, &mut swarm.behaviour_mut().floodsub);
                    }
                    SwarmEvent::Behaviour(ChatEvent::Identify(event)) => {
                        handle_identify_event(event, &mut swarm);
                    }
                    SwarmEvent::Behaviour(ChatEvent::AutoNat(event)) => {
                        handle_autonat_event(event);
                    }
                    SwarmEvent::Behaviour(ChatEvent::Relay(event)) => {
                        handle_relay_event(event);
                    }
                    _ => {}
                }
            }
        }
    }
    
    Ok(())
} 