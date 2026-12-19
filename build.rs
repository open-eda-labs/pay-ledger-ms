fn main() -> std::io::Result<()> {
    tonic_prost_build::compile_protos("contract/proto/ledger/v1/ledger.proto")
}
