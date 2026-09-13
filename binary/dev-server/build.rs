fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Compile the benchmark proto using protox (pure Rust — no protoc binary needed).
    // The proto lives in binary/bench/proto/ so both the server
    // (dev-server) and client (bench) use the same contract.
    let fds = protox::compile(
        ["../bench/proto/benchmark.proto"],
        ["../bench/proto/"],
    )?;

    tonic_build::configure()
        .build_server(true)
        .build_client(false)
        .compile_fds(fds)?;
    Ok(())
}
