fn main() {
    let claims = Vec::<infinite_db::Claim>::new();
    let profile = infinite_db_reader::Profile::higraph();
    let cut = infinite_db::SealedCut::at_ceiling(infinite_db::RevisionId::legacy(1));
    let _ = infinite_db_reader::family::higraph::Higraph::read(&claims, &profile, &cut);
}
