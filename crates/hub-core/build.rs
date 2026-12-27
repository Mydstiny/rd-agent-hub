// The shim uses only the system macOS SDK. No private frameworks or new crates.
use std::{env, path::PathBuf, process::Command};

fn main() {
    if env::var("CARGO_CFG_TARGET_OS").as_deref() != Ok("macos") {
        return;
    }
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let archive = out.join("libskydive.a");
    let object = out.join("skydive.o");
    let arch = env::var("CARGO_CFG_TARGET_ARCH").unwrap();
    let arch = if arch == "aarch64" { "arm64" } else { &arch };
    println!("cargo:rerun-if-changed=src/skydive/platform.m");
    println!("cargo:rerun-if-env-changed=MACOSX_DEPLOYMENT_TARGET");
    let target = env::var("MACOSX_DEPLOYMENT_TARGET").unwrap_or_else(|_| "11.0".into());
    assert!(
        Command::new("xcrun")
            .args([
                "--sdk",
                "macosx",
                "clang",
                "-O2",
                "-fobjc-arc",
                "-Wall",
                "-Werror",
                "-arch",
                arch
            ])
            .arg(format!("-mmacosx-version-min={target}"))
            .args(["-c", "src/skydive/platform.m", "-o"])
            .arg(&object)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new("xcrun")
            .args(["libtool", "-static", "-o"])
            .arg(archive)
            .arg(object)
            .status()
            .unwrap()
            .success()
    );
    println!("cargo:rustc-link-search=native={}", out.display());
    println!("cargo:rustc-link-lib=static=skydive");
    println!("cargo:rustc-link-lib=objc");
    for framework in [
        "AppKit",
        "Foundation",
        "ApplicationServices",
        "Security",
        "CoreAudio",
    ] {
        println!("cargo:rustc-link-lib=framework={framework}");
    }
}
