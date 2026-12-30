//! Stress harness for infinite-db and its reader. See README.md.

mod batch;
mod block;
mod breaks;
mod ladder;
mod model;
mod plug;
mod search;
mod stall;
mod truth;
mod util;
mod worlds;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let arg = |at: usize, default: &str| args.get(at).cloned().unwrap_or(default.to_string());
    match arg(0, "").as_str() {
        "ladder" => ladder::run(&arg(1, "all")),
        "world" => worlds::run(&arg(1, ""), arg(2, "100000").parse().unwrap()),
        "stall" => stall::run(arg(1, "200000").parse().unwrap()),
        "freeze" => stall::grow(arg(1, "60000").parse().unwrap()),
        "writer" => breaks::writer(
            &arg(1, ""),
            arg(2, "0").parse().unwrap(),
            arg(3, "0").parse().unwrap(),
        ),
        "kill" => breaks::kill(arg(1, "300").parse().unwrap()),
        "batch" => batch::run(
            arg(1, "1000000").parse().unwrap(),
            arg(2, "1000000").parse().unwrap(),
        ),
        "swap" => batch::swap(),
        "plug" => {
            if !plug::run(&arg(1, "plug.so"), arg(2, "100").parse().unwrap()) {
                std::process::exit(1);
            }
        }
        "full" => breaks::full(&arg(1, "")),
        "recover" => breaks::recover(&arg(1, "")),
        "damage" => breaks::damage(arg(1, "6").parse().unwrap()),
        "starve" => breaks::starve(
            arg(1, "1000000").parse().unwrap(),
            arg(2, "256").parse().unwrap(),
        ),
        "reopen" => breaks::reopen(
            &arg(1, ""),
            arg(2, "0").parse().unwrap(),
            arg(3, "0").parse().unwrap(),
        ),
        "clock" => breaks::clock(&arg(1, ""), arg(2, "0").parse().unwrap()),
        "block" => block::run(arg(1, "1000").parse().unwrap(), arg(2, "each") == "shared"),
        "search" => search::run(
            &arg(1, "core"),
            arg(2, "3").parse().unwrap(),
            arg(3, "1").parse().unwrap(),
        ),
        "knee" => worlds::knee(arg(1, "16").parse().unwrap()),
        "truth" => {
            let number = |at, default: &str| arg(at, default).parse::<u64>().unwrap();
            if !truth::run(number(1, "1"), number(2, "50"), number(3, "300")) {
                std::process::exit(1);
            }
        }
        _ => eprintln!("usage: stress ladder [shape,shape...]"),
    }
}
