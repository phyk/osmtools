use osmtools::download::ExistingFileMode;
use osmtools::extractor::_load_osm_walking;

fn main() {
    let bounding_box = vec![
        (6.920048187831242, 50.95191352496238),
        (6.914718454317494, 50.95139404663996),
        (6.912244653478552, 50.94960750370038),
        (6.9121243909494865, 50.947946386464025),
        (6.913193727339149, 50.946630066581065),
        (6.916816673975859, 50.94491473824968),
        (6.91963482276293, 50.945722106445714),
        (6.921678024030143, 50.94749420959562),
        (6.926477367692996, 50.95170352804581),
        (6.925129734228591, 50.95228632794152),
        (6.920048187831242, 50.95191352496238),
    ];
    // _load_osm_pois("Koeln", bounding_box, "data", "data/koeln_walking_nodes.csv", "data", false);
    _load_osm_walking(
        "Koeln",
        bounding_box.clone(),
        "data",
        "data",
        ExistingFileMode::LocalOnly,
    );
    // load_osm_cycling("Koeln", bounding_box, "data", "data", false);
}
