//! Shows how much of the time each of your servers was online.
use enum_gg::{Client, Error};

// A figure is None until Enum has watched the server for that whole period. Say so,
// because 0% would be wrong.
fn percent(number: Option<f64>) -> String {
    match number {
        Some(number) => format!("{number}%"),
        None => "not known yet".into(),
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let client = Client::from_env()?; // reads ENUM_KEY

    // An error says what is wrong in words, and err.code() is for your program.
    for server in client.list_servers().await? {
        let up = client.get_uptime(&server.id).await?;
        println!(
            "{}: 24 hours {}, 7 days {}, 30 days {}",
            server.display_name(),
            percent(up.percent24h),
            percent(up.percent7d),
            percent(up.percent30d),
        );
    }
    Ok(())
}
