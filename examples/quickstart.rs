use pulsight::stream::{dial, Error, Message, Options, Payload};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let token = std::env::var("PULSIGHT_API_TOKEN").unwrap_or_default();
    let mint = "9BB6NFEcjBCtnNLFko2FqVQBq8HHM13kCyYcdQbgpump";
    let stream = dial(&token, Options::default()).await?;
    let rooms = [format!("trades.mint.{mint}"), format!("price.mint.{mint}")];
    for r in stream.join(rooms).await? {
        if let Some(refusal) = &r.refusal {
            println!("{} refused: {} {}", r.room, refusal.code, refusal.message);
        }
    }
    loop {
        match stream.next().await? {
            Message::Event(e) => {
                if let Some(Payload::Trade(t)) = &e.data {
                    println!("{} {} {} {}", e.room, t.signature, t.kind, t.qty);
                }
            }
            Message::Gap(g) => println!(
                "{} lost events between {:?} and {:?}: backfill {:?} from REST",
                g.source, g.last, g.next, g.rooms
            ),
            Message::Disconnected(d) => println!(
                "disconnected by {}: the rooms are stale until the stream reconnects",
                d.cause
            ),
            Message::Reconnected(r) => {
                let rooms: Vec<(&str, bool)> = r
                    .rooms
                    .iter()
                    .map(|x| (x.room.as_str(), x.joined()))
                    .collect();
                println!("reconnected after {}: {:?}", r.cause, rooms);
            }
            _ => {}
        }
    }
}
