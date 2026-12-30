use futures_util::TryStreamExt;
use trevrpc::client::Channel;

mod countdown {
    include!(concat!(env!("OUT_DIR"), "/countdown.v1.rs"));
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let channel =
        Channel::builder("https://example.com:50051")?
            .connect()
            .await?;
    let client = countdown::CountdownClient::new(channel);

    let request = countdown::StartRequest { seconds: 3 };
    let mut ticks = client.start(&request).await?;
    while let Some(tick) = ticks.try_next().await? {
        println!("{}", tick.remaining);
    }
    Ok(())
}
