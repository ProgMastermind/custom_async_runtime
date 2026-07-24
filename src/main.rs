use custom_async_runtime::{Delay, Executor};
use std::time::Duration;

fn main() {
    let ex = Executor::new();

    let handle = ex.spawn(async {
        Delay::new(Duration::from_secs(1)).await;
        println!("spawned task: done");
        42
    });

    let result = ex.block_on(async {
        println!("root: starting");
        Delay::new(Duration::from_millis(500)).await;
        let value = handle.await;
        println!("root: got {value}");
        value * 2
    });

    println!("all done, result = {result}");
}
