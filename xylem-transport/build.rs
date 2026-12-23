fn main() {
    println!("cargo:rerun-if-changed=src/ntcp/mlx5_tx_packets.c");
    println!("cargo:rerun-if-changed=src/ntcp/port_memory.c");
    #[cfg(any(feature = "ntcp-dpdk", feature = "ntcp-mlx5"))]
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("linux") {
        // The mlx5 vport TX counters, read by netdev for both backends
        let mut build = cc::Build::new();
        build.file("src/ntcp/mlx5_tx_packets.c");
        #[cfg(feature = "ntcp-dpdk")]
        {
            // ntcp-io-dpdk owns the static PMD and ethdev linkage. These
            // shims only need the target SDK's declarations, including
            // rte_config.h.
            let sdk = pkg_config::Config::new()
                .cargo_metadata(false)
                .statik(true)
                .probe("libdpdk")
                .expect("ntcp-dpdk needs pkg-config and the DPDK SDK");
            build
                .file("src/ntcp/port_memory.c")
                .define("XYLEM_DPDK", None)
                .includes(sdk.include_paths);
        }
        build.compile("xylem_nic_diagnostics");
    }
    #[cfg(feature = "rdma")]
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("linux") {
        pkg_config::probe_library("librdmacm")
            .expect("rdma needs pkg-config and librdmacm (rdma-core)");
    }
}
