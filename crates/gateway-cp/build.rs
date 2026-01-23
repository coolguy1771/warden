fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=../../proto/gateway/controlplane/v1/control_plane.proto");
    println!("cargo:rerun-if-changed=../../proto");
    tonic_prost_build::configure()
        .build_server(true)
        .compile_protos(
            &["../../proto/gateway/controlplane/v1/control_plane.proto"],
            &["../../proto"],
        )?;
    Ok(())
}
