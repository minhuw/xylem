fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=src/shim.c");
    #[cfg(feature = "verbs")]
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("linux") {
        const LIBRARIES: [&str; 2] = ["librdmacm", "libibverbs"];
        let find = |name: &str, link: bool| {
            pkg_config::Config::new()
                .cargo_metadata(link)
                .probe(name)
                .unwrap_or_else(|e| panic!("the verbs feature needs pkg-config and {name}: {e}"))
        };
        let mut build = cc::Build::new();
        for name in LIBRARIES {
            build.includes(find(name, false).include_paths);
        }
        build
            .file("src/shim.c")
            .std("gnu11")
            .warnings(true)
            .extra_warnings(true)
            .warnings_into_errors(true)
            // In debug builds too: it is on the data path, and hardened
            // compilers warn about _FORTIFY_SOURCE without optimization
            .opt_level(3)
            .compile("xylem_rdma_shim");
        // Linked after the shim, which needs them
        for name in LIBRARIES {
            find(name, true);
        }
    }
}
