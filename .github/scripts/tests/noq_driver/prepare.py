"""CI-only driver fixtures; downloaded sources are handled only as data."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import sys
import tomllib

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import graph  # noqa: E402
sys.path.insert(0, str(HERE.parents[1] / "backend"))
import runtime  # noqa: E402
from policy import replace  # noqa: E402

MUTEX_PROBE = '''        #[cfg(test)]
        pub(crate) fn driver_test_available(&self) -> bool {
            self.inner.try_lock().is_ok()
        }

'''
PROTOCOL_SETUP = '''    #[cfg(test)]
    pub(crate) fn driver_test_terminal(&mut self, now: Instant, reason: TransportError, draining: bool) {
        self.close_common();
        self.set_close_timer(now);
        if draining {
            self.state.move_to_draining(Some(reason.into()), &mut self.endpoint_events);
        } else {
            self.state.move_to_closed(reason);
        }
    }

'''
INTERNAL_MODULE = '\n#[cfg(test)]\n#[path = "driver_failure_internals.rs"]\nmod driver_failure;\n'
INGRESS_MODULE = '\n#[cfg(test)]\n#[path = "driver_failure_ingress.rs"]\nmod driver_failure;\n'
# Test builds of noq cannot see cfg(test) items of noq-proto, so these are unconditional.
DATAGRAM_HOOK = '''
impl ConnectionEvent {
    #[doc(hidden)]
    pub fn driver_test_datagram(self) -> bytes::BytesMut {
        match self.0 {
            ConnectionEventInner::Datagram(event) => event.first_decode.driver_test_buffer(),
            _ => panic!("datagram event expected"),
        }
    }
}
'''
DECODE_HOOK = '''
impl PartialDecode {
    pub(crate) fn driver_test_buffer(self) -> bytes::BytesMut {
        self.buf.into_inner()
    }
}
'''


def install_hooks(roots, destination):
    connection = roots["noq"] / "src/connection.rs"
    mutex = roots["noq"] / "src/mutex.rs"
    protocol = roots["noq-proto"] / "src/connection/mod.rs"
    appended = {connection: INTERNAL_MODULE,
                roots["noq"] / "src/endpoint.rs": INGRESS_MODULE,
                roots["noq-proto"] / "src/shared.rs": DATAGRAM_HOOK,
                roots["noq-proto"] / "src/packet.rs": DECODE_HOOK}
    inputs = {path: path.read_text(encoding="utf-8") for path in (*appended, mutex, protocol)}
    if any("driver_test_" in text or "mod driver_failure;" in text for text in inputs.values()):
        raise ValueError("unexpected existing driver inspection hooks")
    anchor = "        pub(crate) fn new(value: T) -> Self {"
    outputs = {
        **{path: inputs[path] + hook for path, hook in appended.items()},
        mutex: replace(inputs[mutex], anchor, MUTEX_PROBE + anchor, count=2),
        protocol: replace(inputs[protocol], runtime.LOCAL_ABORT_API, PROTOCOL_SETUP + runtime.LOCAL_ABORT_API),
    }
    restored = {
        **{path: outputs[path][:-len(hook)] for path, hook in appended.items()},
        mutex: replace(outputs[mutex], MUTEX_PROBE, "", count=2),
        protocol: replace(outputs[protocol], PROTOCOL_SETUP, ""),
    }
    if restored != inputs:
        raise ValueError("fixture hook reversal changed production bodies")
    receipt = {}
    for path, text in outputs.items():
        receipt[str(path.relative_to(destination))] = {
            "production_sha256": hashlib.sha256(inputs[path].encode()).hexdigest(),
            "fixture_sha256": hashlib.sha256(text.encode()).hexdigest(),
            "reversal_matches_production": True,
        }
        path.write_text(text, encoding="utf-8", newline="\n")
    for name in ("internals", "ingress"):
        shutil.copyfile(HERE / "probes" / f"{name}.rs", roots["noq"] / f"src/driver_failure_{name}.rs")
    (destination / "fixture-hooks.json").write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")


def copy_sources(backend, destination):
    destination.mkdir(parents=True, exist_ok=False)
    roots = {}
    for name in ("noq", "noq-proto"):
        source = backend / name / f"{name}-1.7.0"
        target = destination / name
        shutil.copytree(source, target, ignore=shutil.ignore_patterns("target", "__pycache__"))
        roots[name] = target
    return roots


def install_suite(target):
    target.mkdir()
    for name in ("suite.rs", "support.rs"):
        shutil.copyfile(HERE / name, target / name)


def archive_fixture(backend, destination):
    roots = copy_sources(backend, destination)
    root = roots["noq"]
    install_hooks(roots, destination)
    suite = root / "src/driver_failure"
    install_suite(suite)
    (suite / "mod.rs").write_text(
        '#![forbid(unsafe_code)]\nuse crate as noq;\npub(crate) mod suite;\n', encoding="utf-8")
    library = root / "src/lib.rs"
    library.write_text(replace(library.read_text(encoding="utf-8"), "mod tests;",
        "mod tests;\n#[cfg(test)]\nmod driver_failure;"), encoding="utf-8")
    manifest = root / "Cargo.toml"
    manifest.write_text(manifest.read_text(encoding="utf-8") +
        '\n[patch.crates-io]\nnoq-proto = { path = "../noq-proto" }\n', encoding="utf-8")
    lock_path = root / "Cargo.lock"
    original = lock_path.read_bytes()
    blocks = original.decode().split("[[package]]")
    found = 0
    for index, block in enumerate(blocks[1:], 1):
        entry = tomllib.loads("[[package]]" + block)["package"][0]
        if entry["name"] == "noq-proto":
            if entry["version"] != "1.7.0" or entry.get("checksum") != "554fa94a7dd9ef63d7b2dbf7d851466945d4ee6a0f76f512dba1f3a406d2a872":
                raise ValueError("runtime archive protocol identity changed")
            blocks[index] = "\n".join(line for line in block.split("\n")
                if not line.startswith(("source =", "checksum =")))
            found += 1
    if found != 1:
        raise ValueError("runtime archive protocol entry missing")
    lock_path.write_text("[[package]]".join(blocks), encoding="utf-8")
    protocol = roots["noq-proto"] / "src/tests/mod.rs"
    protocol.write_text(protocol.read_text(encoding="utf-8") + "\nmod driver_failure;\n", encoding="utf-8")
    shutil.copyfile(HERE / "protocol.rs", protocol.with_name("driver_failure.rs"))
    print("Runtime archive baseline lock SHA256:", hashlib.sha256(original).hexdigest())
    print("Only noq-proto source identity changes; protocol archive test lock is unchanged.")


def product_fixture(backend, product_lock, baseline_metadata, destination):
    destination.mkdir(parents=True, exist_ok=False)
    install_suite(destination / "src")
    (destination / "src/lib.rs").write_text(
        '#![forbid(unsafe_code)]\nuse noq;\n#[cfg(test)]\nmod suite;\n', encoding="utf-8")
    metadata = json.loads(baseline_metadata.read_text(encoding="utf-8"))
    manifest = '''[package]
name = "noq-driver-product-proof"
version = "0.0.0"
edition = "2024"
publish = false
[workspace]
[dependencies]
'''
    manifest += graph.manifest_dependencies(metadata)
    manifest += "\n[patch.crates-io]\n"
    for name in ("noq", "noq-proto"):
        path = (backend / name / f"{name}-1.7.0").resolve().as_posix()
        manifest += f'{name} = {{ path = {json.dumps(path)} }}\n'
    (destination / "Cargo.toml").write_text(manifest, encoding="utf-8")
    shutil.copyfile(product_lock, destination / "Cargo.lock")
    print("Product fixture mirrors resolved features across the driver dependency closure.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("archive", "counterfactual", "product", "verify-product"))
    parser.add_argument("--backend", type=Path)
    parser.add_argument("--product-lock", type=Path)
    parser.add_argument("--baseline-metadata", type=Path)
    parser.add_argument("--destination", type=Path, required=True)
    args = parser.parse_args()
    if args.action in ("archive", "counterfactual"):
        archive_fixture(args.backend, args.destination)
        if args.action == "counterfactual":
            root = args.destination / "noq"
            connection = root / "src/connection.rs"
            text = runtime.transform_abort(connection.read_text(encoding="utf-8"),
                                           runtime.RUNTIME_ABORT_SWAPS, reverse=True)
            connection.write_text(text, encoding="utf-8")
            endpoint = root / "src/endpoint.rs"
            text = replace(endpoint.read_text(encoding="utf-8"), runtime.ENDPOINT_ABORT_NEW,
                           runtime.ENDPOINT_ABORT_OLD)
            endpoint.write_text(text, encoding="utf-8")
    elif args.action == "product":
        product_fixture(args.backend, args.product_lock, args.baseline_metadata, args.destination)
    else:
        graph.verify(args.product_lock, args.destination / "Cargo.lock", args.baseline_metadata)
