use trevrpc::client::Channel;

mod weather {
    include!(concat!(env!("OUT_DIR"), "/weather.v1.rs"));
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let channel =
        Channel::builder("https://example.com:50051")?
            .connect()
            .await?;
    let client = weather::WeatherClient::new(channel);

    let request =
        weather::GetForecastRequest { city: "Oslo".into() };
    let forecast = client.get_forecast(&request).await?;
    println!(
        "{}, {} °C",
        forecast.summary, forecast.celsius
    );
    Ok(())
}
