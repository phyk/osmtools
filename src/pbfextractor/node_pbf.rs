use super::pbf::{Latitude, LoaderBuildError, Longitude, OsmNodeId};
use geo::Point;
use geo::{Contains, Polygon};
use kiddo::ImmutableKdTree;
use kiddo::SquaredEuclidean;
use log::debug;
use log::warn;
use osmpbfreader::{Node, OsmObj, OsmPbfReader};
use polars::prelude::DataFrame;
use polars::io::SerReader;
use proj4rs::Proj;
use rustc_hash::FxHashMap;
use serde::Serialize;
use std::fs::File;
use std::io::BufReader;
use std::iter::zip;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

pub struct PoiLoader {
    pbf_path: PathBuf,
    filter_geometry: Option<Polygon>,
    pub proj_from: Proj,
    pub proj_to: Proj,
    kdtree: ImmutableKdTree<f64, 2>,
    nodes_to_match: Vec<super::pbf::Node>,
}

#[derive(Debug, Serialize)]
pub struct Poi {
    pub osm_id: OsmNodeId,
    pub lat: Latitude,
    pub long: Longitude,
    pub nearest_osm_node: OsmNodeId,
    pub dist_to_nearest: f64,
    pub poi_type: String,
}

impl Poi {
    fn new(
        osm_id: OsmNodeId,
        lat: Latitude,
        long: Longitude,
        nearest_osm_node: OsmNodeId,
        dist_to_nearest: f64,
        poi_type: String,
    ) -> Poi {
        Poi {
            osm_id,
            lat,
            long,
            nearest_osm_node,
            dist_to_nearest,
            poi_type,
        }
    }
}

#[derive(Default)]
pub struct PoiLoaderBuilder {
    pbf_path: Option<PathBuf>,
    filter_geometry: Option<Polygon>,
    target_crs: Option<u16>,
    nodes_to_match: Option<Vec<super::pbf::Node>>,
}

#[allow(dead_code)]
impl PoiLoaderBuilder {
    pub fn pbf_path<VALUE: Into<PathBuf>>(&mut self, value: VALUE) -> &mut Self {
        let new = self;
        new.pbf_path = Some(value.into());
        new
    }
    pub fn pbf_path_from_str<VALUE: Into<String>>(&mut self, value: VALUE) -> &mut Self {
        let new = self;
        new.pbf_path = Some(Path::new(&value.into()).to_path_buf());
        new
    }
    pub fn filter_geometry<VALUE: Into<Polygon>>(&mut self, value: VALUE) -> &mut Self {
        let new = self;
        new.filter_geometry = Some(value.into());
        new
    }
    pub fn target_crs<VALUE: Into<u16>>(&mut self, value: VALUE) -> &mut Self {
        let new = self;
        new.target_crs = Some(value.into());
        new
    }
    pub fn nodes_to_match<VALUE: Into<Vec<super::pbf::Node>>>(
        &mut self,
        value: VALUE,
    ) -> &mut Self {
        let new = self;
        new.nodes_to_match = Some(value.into());
        new
    }
    pub fn nodes_to_match_parquet<VALUE: Into<String>>(&mut self, value: VALUE) -> &mut Self {
        let new = self;
        match File::open(value.into()) {
            Ok(file) => {
                let node_reader = BufReader::new(file);
                let reader = polars::io::parquet::read::ParquetReader::new(node_reader)
                    .read_parallel(polars::prelude::ParallelStrategy::Auto);
                let df = reader.finish().unwrap();
                new.nodes_to_match_polars(df)
            }
            Err(error) => {
                warn!("{error}");
                warn!("The supplied File could not be opened for matching nodes");
                new
            }
        }
    }
    pub fn nodes_to_match_polars(&mut self, df: DataFrame) -> &mut Self {
        let new = self;
        new.nodes_to_match = Some(
            zip(
                df.column("osm_id")
                    .unwrap()
                    .u64()
                    .expect("wrong dtype on osm id"),
                zip(
                    df.column("lat")
                        .unwrap()
                        .f64()
                        .expect("Lat has wrong dtype"),
                    df.column("long")
                        .unwrap()
                        .f64()
                        .expect("Long has wrong dtype"),
                ),
            )
            .map(|(osm_id, (lat, long))| {
                super::pbf::Node::new(osm_id.unwrap(), lat.unwrap(), long.unwrap())
            })
            .collect(),
        );
        new
    }
    pub fn build(&self) -> Result<PoiLoader, LoaderBuildError> {
        let target_crs = self
            .target_crs
            .as_ref()
            .expect("Requires CRS to be set for any calculation");
        let source_crs = 4326;

        let nodes_to_match = match &self.nodes_to_match {
            Some(value) => value,
            None => panic!("Nodes are necessary for matching"),
        };
        let mut nodes_projected: Vec<Point> = nodes_to_match
            .iter()
            .map(|n| Point::new(n.long, n.lat).to_radians())
            .collect();
        let proj_from = proj4rs::Proj::from_epsg_code(source_crs).unwrap();
        let proj_to = proj4rs::Proj::from_epsg_code(*target_crs).unwrap();
        nodes_projected
            .iter_mut()
            .for_each(|x| proj4rs::transform::transform(&proj_from, &proj_to, x).unwrap());
        let nodes_projected_arr: Vec<[f64; 2]> =
            nodes_projected.iter().map(|p| [p.x(), p.y()]).collect();
        let kdtree = ImmutableKdTree::new_from_slice(&nodes_projected_arr);

        Ok(PoiLoader {
            pbf_path: match self.pbf_path {
                Some(ref value) => Clone::clone(value),
                None => return Err(LoaderBuildError::new("pbf_path".into())),
            },
            filter_geometry: Clone::clone(&self.filter_geometry),
            proj_from,
            proj_to,
            nodes_to_match: nodes_to_match.to_owned(),
            kdtree,
        })
    }
}

impl PoiLoader {
    /// Loads the graph from a pbf file.
    pub fn load_graph(&self) -> Vec<Poi> {
        debug!(
            "Extracting POIs out of: {}",
            self.pbf_path
                .to_str()
                .expect("Path could not be converted to string")
        );
        let fs = File::open(self.pbf_path.as_path()).unwrap();
        let mut reader = OsmPbfReader::new(fs);

        let mut skipped_nodes = 0;

        let mut nodes: Vec<Poi> = reader
            .par_iter()
            .filter_map(|obj| {
                if let Ok(OsmObj::Node(n)) = obj {
                    let result = process_potential_poi(
                        &n,
                        &self.filter_geometry,
                        &self.proj_from,
                        &self.proj_to,
                        &self.kdtree,
                        &self.nodes_to_match,
                        None,
                    );
                    match result {
                        Some(poi) => Some(poi),
                        None => {
                            skipped_nodes += 1;
                            None
                        }
                    }
                } else {
                    None
                }
            })
            .collect();

        reader.rewind().expect("Can't rewind pbf file!");

        let way_nodes: Vec<Poi> = reader
            .get_objs_and_deps(|obj| {
                obj.is_way()
                    && PARKS_ATTRIBUTES
                        .iter()
                        .any(|(k, v)| obj.tags().contains(k, v))
            })
            .unwrap()
            .iter()
            .filter_map(|(_, obj)| {
                if let OsmObj::Node(node) = obj {
                    process_potential_poi(
                        node,
                        &self.filter_geometry,
                        &self.proj_from,
                        &self.proj_to,
                        &self.kdtree,
                        &self.nodes_to_match,
                        Some("Parks".into()),
                    )
                } else {
                    None
                }
            })
            .collect();

        nodes.extend(way_nodes);

        debug!("Collected {} nodes", nodes.len());
        debug!("Calculating Metrics");

        nodes
    }
}

fn process_potential_poi(
    n: &osmpbfreader::Node,
    filter_geometry: &Option<Polygon>,
    proj_from: &proj4rs::Proj,
    proj_to: &proj4rs::Proj,
    kdtree: &ImmutableKdTree<f64, 2>,
    nodes_to_match: &[super::pbf::Node],
    poi_type: Option<String>,
) -> Option<Poi> {
    // Cheapest test first: most nodes have no tags we care about.
    let poi_type = match poi_type {
        Some(t) => t,
        None => {
            if n.tags.is_empty() {
                return None;
            }
            identify_type(n)?
        }
    };
    let lat = f64::from(n.decimicro_lat) / 10_000_000.0;
    let lng = f64::from(n.decimicro_lon) / 10_000_000.0;
    let point_original = geo::Point::new(lng, lat);
    if filter_geometry
        .as_ref()
        .is_some_and(|f| !f.contains(&point_original))
    {
        return None;
    }
    let mut point = geo::Point::new(lng, lat).to_radians();
    proj4rs::transform::transform(proj_from, proj_to, &mut point).unwrap();
    let nearest_node = kdtree.nearest_one::<SquaredEuclidean>(&[point.x(), point.y()]);
    let osm_nearest_node = &nodes_to_match[nearest_node.item as usize];
    Some(Poi::new(
        n.id.0.try_into().unwrap(),
        lat,
        lng,
        osm_nearest_node.osm_id,
        nearest_node.distance.sqrt(),
        poi_type,
    ))
}

const PARKS_ATTRIBUTES: &[(&str, &str)] = &[("leisure", "park"), ("leisure", "dog_park")];
const GROCERY_ATTRIBUTES: &[(&str, &str)] = &[
    ("shop", "alcohol"),
    ("shop", "bakery"),
    ("shop", "beverages"),
    ("shop", "brewing_supplies"),
    ("shop", "butcher"),
    ("shop", "cheese"),
    ("shop", "chocolate"),
    ("shop", "coffee"),
    ("shop", "confectionery"),
    ("shop", "convenience"),
    ("shop", "deli"),
    ("shop", "dairy"),
    ("shop", "farm"),
    ("shop", "frozen_food"),
    ("shop", "greengrocer"),
    ("shop", "health_food"),
    ("shop", "ice_cream"),
    ("shop", "pasta"),
    ("shop", "pastry"),
    ("shop", "seafood"),
    ("shop", "spices"),
    ("shop", "tea"),
    ("shop", "water"),
    ("shop", "supermarket"),
    ("shop", "department_store"),
    ("shop", "general"),
    ("shop", "kiosk"),
    ("shop", "mall"),
];
const EDUCATION_ATTRIBUTES: &[(&str, &str)] = &[
    ("amenity", "college"),
    ("amenity", "driving_school"),
    ("amenity", "kindergarten"),
    ("amenity", "language_school"),
    ("amenity", "music_school"),
    ("amenity", "school"),
    ("amenity", "university"),
];
const HEALTH_ATTRIBUTES: &[(&str, &str)] = &[
    ("amenity", "clinic"),
    ("amenity", "dentist"),
    ("amenity", "doctors"),
    ("amenity", "hospital"),
    ("amenity", "nursing_home"),
    ("amenity", "pharmacy"),
    ("amenity", "social_facility"),
];
const BANKS_ATTRIBUTES: &[(&str, &str)] = &[
    ("amenity", "atm"),
    ("amenity", "bank"),
    ("amenity", "bureau_de_change"),
    ("amenity", "post_office"),
];
const SUSTENANCE_ATTRIBUTES: &[(&str, &str)] = &[
    ("amenity", "restaurant"),
    ("amenity", "pub"),
    ("amenity", "bar"),
    ("amenity", "cafe"),
    ("amenity", "fast_food"),
    ("amenity", "food_court"),
    ("amenity", "ice_cream"),
    ("amenity", "biergarten"),
];
const SHOPS_QUERY: &[(&str, &str)] = &[
    // The next four are also in GROCERY_ATTRIBUTES, which takes priority.
    ("shop", "department_store"),
    ("shop", "general"),
    ("shop", "kiosk"),
    ("shop", "mall"),
    ("shop", "wholesale"),
    ("shop", "baby_goods"),
    ("shop", "bag"),
    ("shop", "boutique"),
    ("shop", "clothes"),
    ("shop", "fabric"),
    ("shop", "fashion_accessories"),
    ("shop", "jewelry"),
    ("shop", "leather"),
    ("shop", "watches"),
    ("shop", "wool"),
    ("shop", "charity"),
    ("shop", "second_hand"),
    ("shop", "variety_store"),
    ("shop", "beauty"),
    ("shop", "chemist"),
    ("shop", "cosmetics"),
    ("shop", "erotic"),
    ("shop", "hairdresser"),
    ("shop", "hairdresser_supply"),
    ("shop", "hearing_aids"),
    ("shop", "herbalist"),
    ("shop", "massage"),
    ("shop", "medical_supply"),
    ("shop", "nutrition_supplements"),
    ("shop", "optician"),
    ("shop", "perfumery"),
    ("shop", "tattoo"),
    ("shop", "agrarian"),
    ("shop", "appliance"),
    ("shop", "bathroom_furnishing"),
    ("shop", "doityourself"),
    ("shop", "electrical"),
    ("shop", "energy"),
    ("shop", "fireplace"),
    ("shop", "florist"),
    ("shop", "garden_centre"),
    ("shop", "garden_furniture"),
    // ("shop", "gas"),
    ("amenity", "fuel"),
    ("shop", "glaziery"),
    ("shop", "groundskeeping"),
    ("shop", "hardware"),
    ("shop", "houseware"),
    ("shop", "locksmith"),
    ("shop", "paint"),
    ("shop", "security"),
    ("shop", "trade"),
    ("shop", "antiques"),
    ("shop", "bed"),
    ("shop", "candles"),
    ("shop", "carpet"),
    ("shop", "curtain"),
    ("shop", "doors"),
    ("shop", "flooring"),
    ("shop", "furniture"),
    ("shop", "household_linen"),
    ("shop", "interior_decoration"),
    ("shop", "kitchen"),
    ("shop", "lighting"),
    ("shop", "tiles"),
    ("shop", "window_blind"),
    ("shop", "computer"),
    ("shop", "electronics"),
    ("shop", "hifi"),
    ("shop", "mobile_phone"),
    ("shop", "radiotechnics"),
    ("shop", "vacuum_cleaner"),
    ("shop", "bicycle"),
    ("shop", "boat"),
    ("shop", "car"),
    ("shop", "car_repair"),
    ("shop", "car_parts"),
    ("shop", "caravan"),
    ("shop", "fuel"),
    ("shop", "fishing"),
    ("shop", "golf"),
    ("shop", "hunting"),
    ("shop", "jetski"),
    ("shop", "military_surplus"),
    ("shop", "motorcycle"),
    ("shop", "outdoor"),
    ("shop", "scuba_diving"),
    ("shop", "ski"),
    ("shop", "snowmobile"),
    ("shop", "swimming_pool"),
    ("shop", "trailer"),
    ("shop", "tyres"),
    ("shop", "art"),
    ("shop", "collector"),
    ("shop", "craft"),
    ("shop", "frame"),
    ("shop", "games"),
    ("shop", "model"),
    ("shop", "music"),
    ("shop", "musical_instrument"),
    ("shop", "photo"),
    ("shop", "camera"),
    ("shop", "trophy"),
    ("shop", "video"),
    ("shop", "video_games"),
    ("shop", "anime"),
    ("shop", "books"),
    ("shop", "gift"),
    ("shop", "lottery"),
    ("shop", "newsagent"),
    ("shop", "stationery"),
    ("shop", "ticket"),
    ("shop", "bookmaker"),
    ("shop", "cannabis"),
    ("shop", "copyshop"),
    ("shop", "dry_cleaning"),
    ("shop", "e-cigarette"),
    ("shop", "funeral_directors"),
    ("shop", "laundry"),
    ("shop", "money_lender"),
    ("shop", "party"),
    ("shop", "pawnbroker"),
    ("shop", "pet"),
    ("shop", "pet_grooming"),
    ("shop", "pest_control"),
    ("shop", "pyrotechnics"),
    ("shop", "religion"),
    ("shop", "storage_rental"),
    ("shop", "tobacco"),
    ("shop", "toys"),
    ("shop", "travel_agency"),
    ("shop", "vacant"),
    ("shop", "weapons"),
    ("shop", "outpost"),
];

/// POI categories, declared in priority order: when a node matches several
/// categories, the one declared first wins.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Category {
    Parks,
    Banks,
    Health,
    Education,
    Sustenance,
    Grocery,
    Shops,
}

impl Category {
    fn name(self) -> &'static str {
        match self {
            Category::Parks => "Parks",
            Category::Banks => "Banks",
            Category::Health => "Health",
            Category::Education => "Education",
            Category::Sustenance => "Sustenance",
            Category::Grocery => "Grocery",
            Category::Shops => "Shops",
        }
    }
}

type TagLookup = FxHashMap<(&'static str, &'static str), Category>;

fn tag_lookup() -> &'static TagLookup {
    static LOOKUP: OnceLock<TagLookup> = OnceLock::new();
    LOOKUP.get_or_init(|| {
        let tables: [(Category, &[(&str, &str)]); 7] = [
            (Category::Parks, PARKS_ATTRIBUTES),
            (Category::Banks, BANKS_ATTRIBUTES),
            (Category::Health, HEALTH_ATTRIBUTES),
            (Category::Education, EDUCATION_ATTRIBUTES),
            (Category::Sustenance, SUSTENANCE_ATTRIBUTES),
            (Category::Grocery, GROCERY_ATTRIBUTES),
            (Category::Shops, SHOPS_QUERY),
        ];
        let mut map = TagLookup::default();
        for (category, pairs) in tables {
            for &pair in pairs {
                // Higher-priority categories are inserted first and keep the pair.
                map.entry(pair).or_insert(category);
            }
        }
        map
    })
}

fn identify_type(n: &Node) -> Option<String> {
    let lookup = tag_lookup();
    n.tags
        .iter()
        .filter_map(|(k, v)| lookup.get(&(k.as_str(), v.as_str())).copied())
        .min()
        .map(|c| c.name().to_string())
}

#[cfg(test)]
mod tests {
    use super::identify_type;
    use osmpbfreader::{Node, NodeId, Tags};

    fn node(tags: &[(&str, &str)]) -> Node {
        let mut t = Tags::new();
        for (k, v) in tags {
            t.insert((*k).into(), (*v).into());
        }
        Node {
            id: NodeId(1),
            tags: t,
            decimicro_lat: 0,
            decimicro_lon: 0,
        }
    }

    #[test]
    fn identify_type_underscore_value() {
        assert_eq!(
            identify_type(&node(&[("amenity", "fast_food")])).as_deref(),
            Some("Sustenance")
        );
        assert_eq!(
            identify_type(&node(&[("leisure", "dog_park")])).as_deref(),
            Some("Parks")
        );
    }

    #[test]
    fn identify_type_priority() {
        // Banks outranks Shops; Grocery outranks Shops for shared pairs.
        assert_eq!(
            identify_type(&node(&[("shop", "books"), ("amenity", "atm")])).as_deref(),
            Some("Banks")
        );
        assert_eq!(
            identify_type(&node(&[("shop", "kiosk")])).as_deref(),
            Some("Grocery")
        );
    }

    #[test]
    fn identify_type_none() {
        assert_eq!(identify_type(&node(&[])), None);
        assert_eq!(identify_type(&node(&[("name", "Foo")])), None);
    }
}
