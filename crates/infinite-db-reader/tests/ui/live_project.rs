fn main() {
    let claims = Vec::<infinite_db::Claim>::new();
    let cut = infinite_db::SealedCut::at_ceiling(infinite_db::RevisionId::legacy(99));
    let profile = infinite_db_reader::Profile::bigraph();
    let forest = infinite_db_reader::family::place::PlaceForest::from_claims(
        &infinite_db_reader::admit(&claims, &cut),
        &profile,
    );
    let links = infinite_db_reader::claim_graph::ClaimGraph::from_claims(&claims, &profile);
    let _ = infinite_db_reader::combinator::project(&forest, &links, 0, &cut);
}
