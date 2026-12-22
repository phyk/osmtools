use crate::download::ExistingFileMode;
use crate::pbfextractor::metrics::{
    BicycleEdgeFilter, CarEdgeFilter, WalkingEdgeFilter,
};
use crate::pbfextractor::node_pbf::PoiLoaderBuilder;
use crate::pbfextractor::pbf::{load_networks, Edge, Network, Node};
use crate::pbfextractor::speed_class::{Highway, SpeedZone};
use crate::struct_to_dataframe;
use geo::{LineString, Polygon};
use log::info;
use polars::df;
use polars::frame::DataFrame;
use polars::prelude::PolarsResult;
use std::fs::File;
use std::io::{self, BufWriter};
use std::path::PathBuf;

fn get_edge_outpath(outpath: &str, city_name: &str, network_type: &str) -> String {
    let mut outpath_edges = get_outpath(outpath, city_name, network_type);
    outpath_edges.push_str("_edges.parquet");
    outpath_edges
}

fn get_node_outpath(outpath: &str, city_name: &str, network_type: &str) -> String {
    let mut outpath_node = get_outpath(outpath, city_name, network_type);
    outpath_node.push_str("_nodes.parquet");
    outpath_node
}

fn get_outpath(outpath: &str, city_name: &str, network_type: &str) -> String {
    let mut outpath = outpath.to_owned();
    outpath.push('/');
    outpath.push_str(&city_name.to_lowercase());
    outpath.push('_');
    outpath.push_str(network_type);
    outpath
}

pub fn _load_osm_pois(
    city_name: &str,
    geometry_vec: Vec<(f64, f64)>,
    archive_path: &str,
    nodes_to_match_path: Option<&str>,
    nodes_to_match_df: Option<&DataFrame>,
    outpath: &str,
    mode: ExistingFileMode,
) -> DataFrame {
    let bounding_box = Polygon::new(LineString::from(geometry_vec), vec![]);
    let pbf_path = crate::download::download(&city_name.into(), &archive_path.into(), mode)
        .expect("Download failed or Path not existing");

    // Then give kdtree to PoiLoader, or create it inside of PoiLoader from nodes from csv
    // Search nearest neighbor in loop in PoiLoader
    let mut osm_loader_builder = PoiLoaderBuilder::default();

    osm_loader_builder
        .target_crs(4839u16)
        .filter_geometry(bounding_box)
        .pbf_path(pbf_path);
    if let Some(df) = nodes_to_match_df {
        osm_loader_builder.nodes_to_match_polars(df.clone());
    }
    if let Some(path) = nodes_to_match_path {
        osm_loader_builder.nodes_to_match_parquet(path);
    }
    let osm_loader = osm_loader_builder.build().expect("Parameter missing");
    let outpath_nodes = get_node_outpath(outpath, city_name, "pois");

    let nodes = osm_loader.load_graph();
    let output_file_nodes = File::create(outpath_nodes).unwrap();
    let node_writer = BufWriter::new(output_file_nodes);

    let parquet_writer = polars::io::parquet::write::ParquetWriter::new(node_writer);
    let mut df = struct_to_dataframe!(
        nodes,
        [
            osm_id,
            lat,
            long,
            nearest_osm_node,
            dist_to_nearest,
            poi_type
        ]
    )
    .unwrap();
    parquet_writer.finish(&mut df).unwrap();
    df
}

/// Walking, cycling and driving networks, each as `(nodes, edges)`.
pub struct NetworkFrames {
    pub walking: (DataFrame, DataFrame),
    pub cycling: (DataFrame, DataFrame),
    pub driving: (DataFrame, DataFrame),
}

const TARGET_CRS: u16 = 4839;

fn pbf_path_and_geometry(
    city_name: &str,
    geometry_vec: Vec<(f64, f64)>,
    archive_path: &str,
    mode: ExistingFileMode,
) -> (PathBuf, Polygon) {
    let bounding_box = Polygon::new(LineString::from(geometry_vec), vec![]);
    let pbf_path = crate::download::download(&city_name.into(), &archive_path.into(), mode)
        .expect("Download failed or Path not existing");
    (pbf_path, bounding_box)
}

/// Loads the walking, cycling and driving networks with two passes over the
/// pbf file in total, instead of two per network. Each network's nodes and
/// edges are also written as parquet files to `outpath`.
pub fn _load_osm_networks(
    city_name: &str,
    geometry_vec: Vec<(f64, f64)>,
    cycling_reverse_edges: &bool,
    archive_path: &str,
    outpath: &str,
    mode: ExistingFileMode,
) -> NetworkFrames {
    let (pbf_path, bounding_box) =
        pbf_path_and_geometry(city_name, geometry_vec, archive_path, mode);
    let networks = [
        Network {
            edge_filter: &WalkingEdgeFilter,
            reverse_edges: true,
        },
        Network {
            edge_filter: &BicycleEdgeFilter,
            reverse_edges: *cycling_reverse_edges,
        },
        Network {
            edge_filter: &CarEdgeFilter,
            reverse_edges: false,
        },
    ];
    let graphs = load_networks(&pbf_path, Some(&bounding_box), 4326, TARGET_CRS, &networks);
    let [walking, cycling, driving] =
        <[_; 3]>::try_from(graphs).unwrap_or_else(|_| panic!("Expected one graph per network"));
    let write = |(nodes, edges): (Vec<Node>, Vec<Edge>), network_type: &str| {
        write_graph(&nodes, &edges, outpath, city_name, network_type).expect("Error in writing")
    };
    NetworkFrames {
        walking: write(walking, "walking"),
        cycling: write(cycling, "cycling"),
        driving: write(driving, "driving"),
    }
}

fn write_graph(
    nodes: &[Node],
    edges: &[Edge],
    outpath: &str,
    city_name: &str,
    network_type: &str,
) -> Result<(DataFrame, DataFrame), io::Error> {
    let outpath_edges = get_edge_outpath(outpath, city_name, network_type);
    let outpath_nodes = get_node_outpath(outpath, city_name, network_type);
    let edge_writer = BufWriter::new(File::create(&outpath_edges)?);
    let node_writer = BufWriter::new(File::create(&outpath_nodes)?);

    info!("Writing edges to {}", outpath_edges);
    let mut parquet_writer = polars::io::parquet::write::ParquetWriter::new(edge_writer);
    let mut df_edges = edges_to_dataframe(edges).unwrap();
    parquet_writer.finish(&mut df_edges).unwrap();

    info!("Writing nodes to {}", outpath_nodes);
    parquet_writer = polars::io::parquet::write::ParquetWriter::new(node_writer);
    let mut df_nodes = struct_to_dataframe!(nodes, [osm_id, lat, long]).unwrap();
    parquet_writer.finish(&mut df_nodes).unwrap();
    Ok((df_nodes, df_edges))
}

/// Edge table; the speed-class columns are null for networks that do not
/// classify speed. Zone and highway are strings, to be cast to an Enum of
/// `SpeedZone::ALL` / `Highway::ALL` by the consumer.
fn edges_to_dataframe(edges: &[Edge]) -> PolarsResult<DataFrame> {
    let class = |e: &Edge| e.speed_class.unwrap_or_default();
    df! {
        "source_osm" => edges.iter().map(|e| e.source_osm).collect::<Vec<_>>(),
        "dest_osm" => edges.iter().map(|e| e.dest_osm).collect::<Vec<_>>(),
        "length" => edges.iter().map(|e| e.length).collect::<Vec<_>>(),
        "maxspeed_kmh" => edges.iter().map(|e| class(e).maxspeed_kmh).collect::<Vec<_>>(),
        "maxspeed_zone" => edges
            .iter()
            .map(|e| class(e).maxspeed_zone.map(SpeedZone::as_str))
            .collect::<Vec<_>>(),
        "highway" => edges
            .iter()
            .map(|e| class(e).highway.map(Highway::as_str))
            .collect::<Vec<_>>(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integration_test_osm_networks() {
        let bounding_box = vec![
            (3.22183, 51.20391),
            (3.23663, 51.20391),
            (3.23663, 51.20887),
            (3.22183, 51.20887),
            (3.22183, 51.20391),
        ];
        let networks = _load_osm_networks(
            "Bruegge",
            bounding_box,
            &false,
            "data",
            "test",
            ExistingFileMode::LocalOnly,
        );

        let (nodes, edges) = networks.walking;
        assert_eq!(nodes.shape(), (1813, 3));
        assert_eq!(edges.shape(), (4032, 6));
        assert_eq!(edges.column("highway").unwrap().null_count(), 4032);

        let (nodes, edges) = networks.cycling;
        assert_eq!(nodes.shape(), (1653, 3));
        assert_eq!(edges.shape(), (3325, 6));

        let (nodes, edges) = networks.driving;
        assert_eq!(nodes.shape(), (470, 3));
        assert_eq!(edges.shape(), (659, 6));
        // Every car edge has a road class; limits are only as tagged.
        assert_eq!(edges.column("highway").unwrap().null_count(), 0);
        assert!(edges.column("maxspeed_kmh").unwrap().null_count() < 659);

        for network_type in ["walking", "cycling", "driving"] {
            for file in [
                get_node_outpath("test", "Bruegge", network_type),
                get_edge_outpath("test", "Bruegge", network_type),
            ] {
                assert!(std::path::Path::new(&file).exists(), "{file}");
            }
        }
    }

    #[test]
    fn integration_test_osm_networks_cycling_reverse_edges() {
        let bounding_box = vec![
            (3.22183, 51.20391),
            (3.23663, 51.20391),
            (3.23663, 51.20887),
            (3.22183, 51.20887),
            (3.22183, 51.20391),
        ];
        // Own directory, so this never writes the files the other test checks.
        let tmp = std::env::temp_dir().join(format!("osmtools_reverse_{}", std::process::id()));
        std::fs::create_dir_all(&tmp).unwrap();
        let load = |reverse| {
            _load_osm_networks(
                "Bruegge",
                bounding_box.clone(),
                &reverse,
                "data",
                tmp.to_str().unwrap(),
                ExistingFileMode::LocalOnly,
            )
        };
        let (one_way, both_ways) = (load(false), load(true));
        // Reversing adds the opposite direction of one-way cycling edges only.
        assert!(both_ways.cycling.1.height() > one_way.cycling.1.height());
        assert!(both_ways.walking.1.equals_missing(&one_way.walking.1));
        assert!(both_ways.driving.1.equals_missing(&one_way.driving.1));
        std::fs::remove_dir_all(&tmp).unwrap();
    }

    #[test]
    fn integration_test_osm_pois() {
        let bounding_box = vec![
            (3.22183, 51.20391),
            (3.23663, 51.20391),
            (3.23663, 51.20887),
            (3.22183, 51.20887),
            (3.22183, 51.20391),
        ];
        let result = _load_osm_pois(
            "Bruegge",
            bounding_box,
            "data",
            Some("test/bruegge_poitest_walking_nodes.parquet"),
            None,
            "test",
            ExistingFileMode::LocalOnly,
        );
        assert_eq!(result.shape(), (304, 6));
    }
}
