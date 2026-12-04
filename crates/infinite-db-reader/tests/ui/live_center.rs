fn main() {
    let claims = Vec::<infinite_db::Claim>::new();
    let profile = infinite_db_reader::Profile::hypergraph();
    let live = infinite_db_reader::family::hyper::read(&claims, &profile);
    let _ = infinite_db_reader::algo::analytics::center_periphery(&live);
}
