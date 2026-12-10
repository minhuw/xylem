fn main() {
    println!("cargo:rerun-if-changed=src/ntcp/mlx5_tx_packets.c");
    println!("cargo:rerun-if-changed=src/ntcp/port_memory.c");
    #[cfg(feature = "ntcp-dpdk")]
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("linux") {
        // ntcp-io-dpdk owns the static PMD and ethdev linkage. This shim
        // only needs the target SDK's declarations, including rte_config.h.
        let sdk = pkg_config::Config::new()
            .cargo_metadata(false)
            .statik(true)
            .probe("libdpdk")
            .expect("ntcp-dpdk needs pkg-config and the DPDK SDK");
        cc::Build::new()
            .file("src/ntcp/mlx5_tx_packets.c")
            .file("src/ntcp/port_memory.c")
            .includes(sdk.include_paths)
            .compile("xylem_dpdk_diagnostics");
    }
}
