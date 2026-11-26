use std::env;
use std::path::PathBuf;

fn main() {
    println!("cargo:rerun-if-changed=csrc/fuse_shim.c");
    println!("cargo:rerun-if-env-changed=MERKLEFS_LIBFUSE_DIR");
    println!("cargo:rerun-if-env-changed=MERKLEFS_LIBURING_DIR");

    let libfuse_dir = env::var("MERKLEFS_LIBFUSE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/tmp/merklefs-build/libfuse"));
    let liburing_dir = env::var("MERKLEFS_LIBURING_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/tmp/merklefs-build/liburing-install"));

    let mut build = cc::Build::new();
    build
        .file("csrc/fuse_shim.c")
        .define("FUSE_USE_VERSION", "318")
        .define("_FILE_OFFSET_BITS", "64")
        .define("_GNU_SOURCE", None)
        .flag_if_supported("-Wall")
        .flag_if_supported("-Wextra")
        .flag_if_supported("-Wno-unused-parameter");

    let custom_include = libfuse_dir.join("include");
    let custom_build_dir = libfuse_dir.join("build");
    let custom_lib_dir = custom_build_dir.join("lib");

    if custom_include.exists() && custom_lib_dir.exists() {
        build.include(&custom_include);
        build.include(&custom_build_dir);
        println!("cargo:rustc-link-search=native={}", custom_lib_dir.display());
        println!("cargo:rustc-link-arg=-Wl,-rpath,{}", custom_lib_dir.display());
        if liburing_dir.join("lib").exists() {
            println!(
                "cargo:rustc-link-search=native={}",
                liburing_dir.join("lib").display()
            );
            println!(
                "cargo:rustc-link-arg=-Wl,-rpath,{}",
                liburing_dir.join("lib").display()
            );
        }
    } else {
        // Fallback to system libfuse3 headers (typically /usr/include/fuse3)
        build.include("/usr/include/fuse3");
    }

    build.compile("merklefs_fuse_shim");
    println!("cargo:rustc-link-lib=dylib=fuse3");
}
