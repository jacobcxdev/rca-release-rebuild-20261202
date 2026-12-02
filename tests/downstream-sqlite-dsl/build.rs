//! Asks Cargo to watch the directory that supplies the embedded migrations.

fn main() {
    println!("cargo::rerun-if-changed=migrations");
}
