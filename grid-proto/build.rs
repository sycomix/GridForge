fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Ensure a protoc binary is available, use vendored protoc if not present.
    // Add diagnostics to help with platform-specific failures.
    if std::env::var("PROTOC").is_err() {
        match protoc_bin_vendored::protoc_bin_path() {
            Ok(pb) => {
                println!("[build.rs] protoc_bin_vendored path: {}", pb.display());
                if !pb.exists() {
                    println!("[build.rs] vendored protoc path does not exist: {}", pb.display());
                } else {
                    // quick --version probe
                    match std::process::Command::new(&pb).arg("--version").output() {
                        Ok(o) => {
                            println!("[build.rs] protoc --version stdout: {}", String::from_utf8_lossy(&o.stdout));
                        }
                        Err(e) => {
                            println!("[build.rs] failed to execute vendored protoc: {}", e);
                        }
                    }
                }
                std::env::set_var("PROTOC", pb.display().to_string());
            }
            Err(e) => {
                println!("[build.rs] protoc_bin_vendored::protoc_bin_path() error: {}", e);
            }
        }
    } else {
        println!("[build.rs] PROTOC provided in environment: {}", std::env::var("PROTOC").unwrap());
    }

    // Let tonic/prost write generated code into OUT_DIR (default). Writing into source tree
    // may cause path issues on Windows during codegen.
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile(&["proto/grid.proto"], &["proto"]).map_err(|e| {
            println!("[build.rs] tonic_build compile error: {}", e);
            e
        })?;

    println!("cargo:rerun-if-changed=proto/grid.proto");

    Ok(())
}
