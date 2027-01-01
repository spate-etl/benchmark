"""Tuning only: gives the arm another global allocator. Usage: alloc-arm.py <jemalloc|mimalloc01|mimalloc3>, from the arm's worktree."""
import sys
dep, ty = {
    "jemalloc": ('tikv-jemallocator = "=0.8.0"', "tikv_jemallocator::Jemalloc"),
    "mimalloc01": ('mimalloc = "=0.1.52"', "mimalloc::MiMalloc"),
    "mimalloc3": ('mimalloc = "=3.7.3"', "mimalloc::MiMalloc"),
}[sys.argv[1]]
def edit(p, a, b):
    s = open(p).read(); assert s.count(a) == 1, (p, a); open(p, "w").write(s.replace(a, b))
edit("entrants/spate/Cargo.toml", "spate-avro = { workspace = true }", f"spate-avro = {{ workspace = true }}\n{dep}")
edit("entrants/spate/src/main.rs", "fn main() {\n", f"#[global_allocator]\nstatic ALLOC: {ty} = {ty};\n\nfn main() {{\n")
