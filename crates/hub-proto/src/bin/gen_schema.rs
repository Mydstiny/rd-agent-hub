use std::env;
use std::fs;
use std::path::PathBuf;
use std::process;

fn main() {
    let check_only = env::args().any(|a| a == "--check");
    let workspace_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .parent()
        .expect("workspace root")
        .to_path_buf();

    let schema_dir = workspace_root.join("schema");
    let json_path = schema_dir.join("hub-v2.schema.json");
    let ts_path = schema_dir.join("hub-v2.d.ts");

    let json_content = hub_proto::ts_gen::generate_json_schema();
    let ts_content = hub_proto::ts_gen::generate_typescript_defs();

    if check_only {
        let mut ok = true;
        for (path, expected) in [(&json_path, &json_content), (&ts_path, &ts_content)] {
            match fs::read_to_string(path) {
                Ok(actual) if actual == *expected => {}
                Ok(_) => {
                    eprintln!("schema drift detected: {}", path.display());
                    ok = false;
                }
                Err(err) => {
                    eprintln!("missing schema file {}: {err}", path.display());
                    ok = false;
                }
            }
        }
        if !ok {
            process::exit(1);
        }
        println!("schema parity check: PASS");
    } else {
        fs::create_dir_all(&schema_dir).expect("create schema dir");
        fs::write(&json_path, json_content).expect("write hub-v2.schema.json");
        fs::write(&ts_path, ts_content).expect("write hub-v2.d.ts");
        println!(
            "generated {} and {}",
            json_path.display(),
            ts_path.display()
        );
    }
}
