// The strip shown beside System Settings is AppKit: built with the system SDK only, as hub-core does for Skydive.
use std::{env, path::PathBuf, process::Command};

fn main() {
    tauri_build::build();
    if env::var("CARGO_CFG_TARGET_OS").as_deref() != Ok("macos") {
        return;
    }
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let object = out.join("access_panel.o");
    let arch = env::var("CARGO_CFG_TARGET_ARCH").unwrap();
    let arch = if arch == "aarch64" { "arm64" } else { &arch };
    println!("cargo:rerun-if-changed=native/access_panel.m");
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
                "-Werror"
            ])
            .args(["-arch", arch])
            .arg(format!("-mmacosx-version-min={target}"))
            .args(["-c", "native/access_panel.m", "-o"])
            .arg(&object)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new("xcrun")
            .args(["libtool", "-static", "-o"])
            .arg(out.join("libaccesspanel.a"))
            .arg(&object)
            .status()
            .unwrap()
            .success()
    );
    println!("cargo:rustc-link-search=native={}", out.display());
    println!("cargo:rustc-link-lib=static=accesspanel");
    for framework in ["AppKit", "ApplicationServices", "QuartzCore"] {
        println!("cargo:rustc-link-lib=framework={framework}");
    }
}
