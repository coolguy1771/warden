fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_prost_build::configure()
        .build_client(true)
        .compile_protos(&["../../proto/control_plane.proto"], &["../../proto"])?;
    Ok(())
}
