use crate::{
    config::{Config, Paths},
    hub::Hub,
};

const HELP: &str = "\
dacq hub places jobs for all machines of the fleet. Run it on one machine that is always on. It listens
only on that machine's Tailscale address, which it prints. Set `fleet.hub` to that address on every
machine. (On the hub itself its short name will not do: it often means 127.0.1.1.)

`dacq service install hub` starts it at every login.
";

pub async fn main(mut args: lexopt::Parser) -> anyhow::Result<i32> {
    if let Some(arg) = args.next()? {
        if matches!(arg, lexopt::Arg::Long("help") | lexopt::Arg::Short('h')) {
            print!("{HELP}");
            return Ok(0);
        }
        return Err(arg.unexpected().into());
    }
    let paths = Paths::find()?;
    let hub = Hub::bind(&Config::load(&paths)?, &paths).await?;
    eprintln!("dacq: the hub listens on {}", hub.addr()?);
    hub.run().await;
    Ok(0)
}
