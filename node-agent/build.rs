fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile(
            &["../api/proto/v1/sandbox.proto"],
            &["../api/proto"], // include paths
        )?;
    Ok(())
}
