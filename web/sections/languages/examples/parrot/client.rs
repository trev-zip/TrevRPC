use futures_util::TryStreamExt;
use trevrpc::client::Channel;

mod parrot {
    include!(concat!(env!("OUT_DIR"), "/parrot.v1.rs"));
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let channel =
        Channel::builder("https://example.com:50051")?
            .connect()
            .await?;
    let client = parrot::ParrotClient::new(channel);

    let (sender, mut replies) =
        client.repeat().await?.split();
    for text in ["hello", "pretty bird"] {
        sender
            .send(parrot::Phrase { text: text.into() })
            .await?;
        if let Some(reply) = replies.try_next().await? {
            println!("{}", reply.text);
        }
    }
    sender.finish()?;
    // The call succeeded once its replies end.
    while replies.try_next().await?.is_some() {}
    Ok(())
}
