use std::io::{BufRead, IsTerminal, Read};

use anyhow::{Result, bail};

use crate::{config::Paths, hub::Token};

const HELP: &str = "\
Every machine of the fleet has the same secret token.

  dacq token create   make one, on the first machine
  dacq token import   read it from stdin, on every other machine
  dacq token status   show whether this machine has one, and its fingerprint
";

pub async fn main(mut args: lexopt::Parser) -> Result<i32> {
    use lexopt::Arg::{Long, Short, Value};
    let command = match args.next()? {
        Some(Value(v)) => v,
        None | Some(Long("help") | Short('h')) => {
            print!("{HELP}");
            return Ok(0);
        }
        Some(arg) => return Err(arg.unexpected().into()),
    };
    if args.next()?.is_some() {
        // Not repeated here: it is probably the token.
        bail!(
            "`dacq token` takes one word; it reads a token only from stdin, never from an argument"
        );
    }
    let paths = Paths::find()?;
    match command.to_str().unwrap_or_default() {
        "create" => create(&paths),
        "import" => import(&paths, &mut std::io::stdin().lock()),
        "status" => status(&paths),
        _ => bail!("unknown command; `dacq token` lists them"),
    }
}

fn create(paths: &Paths) -> Result<i32> {
    let file = paths.token_file();
    if file.exists() {
        bail!(
            "this machine already has a token; delete {} first if you want a new one everywhere",
            file.display()
        );
    }
    let token = Token::generate()?;
    token.store(paths)?;
    println!("Created {} ({}).", file.display(), token.fingerprint());
    println!("Give it to each other machine without showing it, such as:");
    let file = file.display();
    if cfg!(windows) {
        println!("  Get-Content \"{file}\" | ssh MACHINE dacq token import"); // PowerShell has no <
    } else {
        println!("  ssh MACHINE dacq token import < \"{file}\"");
    }
    Ok(0)
}

fn import(paths: &Paths, input: &mut impl BufRead) -> Result<i32> {
    if std::io::stdin().is_terminal() {
        eprintln!("dacq: paste the token and press Enter");
    }
    let mut line = String::new();
    input.take(1024).read_line(&mut line)?;
    let token = Token::parse(&line)?;
    token.store(paths)?;
    println!(
        "Saved {} ({}). Restart dacq here to use it.",
        paths.token_file().display(),
        token.fingerprint()
    );
    Ok(0)
}

fn status(paths: &Paths) -> Result<i32> {
    match Token::load(paths) {
        Ok(token) => {
            println!(
                "{} is in place. Its fingerprint is {}, the same on every machine of the fleet.",
                paths.token_file().display(),
                token.fingerprint()
            );
            Ok(0)
        }
        Err(e) => {
            println!("{e:#}");
            Ok(1)
        }
    }
}
