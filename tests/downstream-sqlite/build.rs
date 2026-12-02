//! Rebuilds the embedded migrations when a migration directory is added or removed.

fn main() {
    println!("cargo::rerun-if-changed=migrations");
}
