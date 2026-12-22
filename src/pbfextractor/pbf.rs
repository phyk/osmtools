use geo::{Contains, Polygon};
/*
Pbfextractor creates graph files for the cycle-routing projects from pbf and srtm data
Copyright (C) 2018  Florian Barth

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU General Public License as published by
the Free Software Foundation, either version 3 of the License, or
(at your option) any later version.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
GNU General Public License for more details.

You should have received a copy of the GNU General Public License
along with this program.  If not, see <https://www.gnu.org/licenses/>.
*/
use osmpbfreader::{OsmObj, OsmPbfReader, Way};
use proj4rs::transform::{Transform, TransformClosure};

use super::metrics::EdgeFilter;
use super::speed_class::SpeedClass;
use log::debug;
use rustc_hash::{FxHashMap, FxHashSet};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt::Display;
use std::fs::File;
use std::path::Path;

pub type MetricIndices = BTreeMap<String, usize>;
#[derive(Debug)]
pub struct LoaderBuildError {
    source: String,
}
impl LoaderBuildError {
    pub fn new(source: String) -> LoaderBuildError {
        LoaderBuildError { source }
    }
}

impl Error for LoaderBuildError {}
impl Display for LoaderBuildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Missing required field {}", self.source)
    }
}

/// Object-safe view of an [`EdgeFilter`], so networks with different filter
/// types can be loaded together.
pub trait WayFilter {
    fn is_invalid(&self, tags: &osmpbfreader::Tags) -> bool;
    fn speed_class(&self, tags: &osmpbfreader::Tags) -> Option<SpeedClass>;
}

impl<F: EdgeFilter> WayFilter for F {
    fn is_invalid(&self, tags: &osmpbfreader::Tags) -> bool {
        EdgeFilter::is_invalid(self, tags)
    }
    fn speed_class(&self, tags: &osmpbfreader::Tags) -> Option<SpeedClass> {
        EdgeFilter::speed_class(self, tags)
    }
}

/// One network to extract: which ways belong to it and whether every way is
/// traversable in both directions.
#[derive(Clone, Copy)]
pub struct Network<'a> {
    pub edge_filter: &'a dyn WayFilter,
    pub reverse_edges: bool,
}

/// Loads several networks from one pbf file, reading it exactly twice: one
/// pass over the ways (every network's filter runs on each way) and one pass
/// over the nodes referenced by any network.
///
/// Returns one `(nodes, edges)` per network, in the order of `networks`. Each
/// result is the same as loading that network on its own: its nodes are those
/// referenced by its own ways (and inside `filter_geometry`), in pbf order.
pub fn load_networks(
    pbf_path: &Path,
    filter_geometry: Option<&Polygon>,
    source_crs: u16,
    target_crs: u16,
    networks: &[Network],
) -> Vec<(Vec<Node>, Vec<Edge>)> {
    debug!(
        "Extracting data out of: {}",
        pbf_path
            .to_str()
            .expect("Path could not be converted to string")
    );
    let fs = File::open(pbf_path).unwrap();
    let mut reader = OsmPbfReader::new(fs);

    let mut edges: Vec<Vec<Edge>> = networks.iter().map(|_| Vec::new()).collect();
    let mut id_sets: Vec<FxHashSet<osmpbfreader::NodeId>> =
        networks.iter().map(|_| FxHashSet::default()).collect();
    for obj in reader.par_iter() {
        if let Ok(OsmObj::Way(w)) = obj {
            for (i, network) in networks.iter().enumerate() {
                if process_way(network, &w, &mut edges[i]) {
                    id_sets[i].extend(w.nodes.iter().copied());
                }
            }
        }
    }
    for (i, e) in edges.iter().enumerate() {
        debug!("Collected {} edges for network {}", e.len(), i);
    }
    reader.rewind().expect("Can't rewind pbf file!");

    let union_of_sets: FxHashSet<osmpbfreader::NodeId>;
    let union = if let [ids] = id_sets.as_slice() {
        ids
    } else {
        union_of_sets = id_sets.iter().flatten().copied().collect();
        &union_of_sets
    };
    let mut skipped_nodes = 0;
    let all_nodes: Vec<Node> = reader
        .par_iter()
        .filter_map(|obj| match obj {
            Ok(OsmObj::Node(n)) if union.contains(&n.id) => {
                let lat = f64::from(n.decimicro_lat) / 10_000_000.0;
                let lng = f64::from(n.decimicro_lon) / 10_000_000.0;
                let point = geo::Point::new(lng, lat);
                if filter_geometry.is_some_and(|f| !f.contains(&point)) {
                    skipped_nodes += 1;
                    None
                } else {
                    Some(Node::new(n.id.0.try_into().unwrap(), lat, lng))
                }
            }
            _ => None,
        })
        .collect();
    debug!(
        "Collected {} nodes, skipped {} outside the geometry",
        all_nodes.len(),
        skipped_nodes
    );

    // Build the projections once and project every node once.
    let from = proj4rs::Proj::from_epsg_code(source_crs).unwrap();
    let to = proj4rs::Proj::from_epsg_code(target_crs).unwrap();
    let projected: FxHashMap<OsmNodeId, (f64, f64)> = all_nodes
        .iter()
        .map(|n| (n.osm_id, project(&from, &to, n)))
        .collect();

    edges
        .into_iter()
        .zip(id_sets)
        .map(|(mut edges, ids)| {
            let nodes: Vec<Node> = if networks.len() == 1 {
                all_nodes.clone()
            } else {
                all_nodes
                    .iter()
                    .filter(|n| ids.contains(&osmpbfreader::NodeId(n.osm_id as i64)))
                    .copied()
                    .collect()
            };
            if filter_geometry.is_some() {
                debug!("Filtering nodes and edges based on geometry");
                // An edge's endpoints are in its own network's id set, so being
                // projected means being one of this network's kept nodes.
                edges.retain(|e| {
                    projected.contains_key(&e.source_osm) && projected.contains_key(&e.dest_osm)
                });
            }
            calculate_lengths(&projected, &mut edges);

            debug!("Deleting duplicate and dominated edges");
            delete_duplicate_edges(&mut edges);
            let edges = delete_dominated_edges(edges);
            (nodes, edges)
        })
        .collect()
}

/// Appends the edges of `w` to `edges` if the way belongs to `network`;
/// returns whether it does.
fn process_way(network: &Network, w: &Way, edges: &mut Vec<Edge>) -> bool {
    if network.edge_filter.is_invalid(&w.tags) {
        return false;
    }
    let is_one_way = !network.reverse_edges && is_one_way(w);
    let speed_class = network.edge_filter.speed_class(&w.tags);
    for (index, node) in w.nodes[0..(w.nodes.len() - 1)].iter().enumerate() {
        let edge = Edge::with_speed_class(
            node.0 as OsmNodeId,
            w.nodes[index + 1].0 as OsmNodeId,
            speed_class,
        );
        edges.push(edge);
        if !is_one_way {
            let edge = Edge::with_speed_class(
                w.nodes[index + 1].0 as OsmNodeId,
                node.0 as OsmNodeId,
                speed_class,
            );
            edges.push(edge);
        }
    }
    true
}

fn is_one_way(way: &Way) -> bool {
    let one_way = way.tags.get("oneway");
    let highway = way.tags.get("highway");
    let junction = way.tags.get("junction");
    match one_way.map(smartstring::SmartString::as_ref) {
        Some("yes") | Some("true") => true,
        Some("no") | Some("false") => false,
        _ => {
            highway.map(|h| h == "motorway").unwrap_or(false)
                || junction
                    .map(|j| j == "roundabout" || j == "circular")
                    .unwrap_or(false)
        }
    }
}

fn calculate_lengths(projected: &FxHashMap<OsmNodeId, (f64, f64)>, edges: &mut [Edge]) {
    for e in edges.iter_mut() {
        let (sx, sy) = projected[&e.source_osm];
        let (dx, dy) = projected[&e.dest_osm];
        e.length = (sx - dx).hypot(sy - dy);
    }
}

fn delete_duplicate_edges(edges: &mut Vec<Edge>) {
    edges.sort_by(|e1, e2| {
        let mut result = e1.source_osm.cmp(&e2.source_osm);
        if result == Ordering::Equal {
            result = e1.dest_osm.cmp(&e2.dest_osm);
        }
        if result == Ordering::Equal {
            result = e1.speed_class.cmp(&e2.speed_class);
        }
        if result == Ordering::Equal {
            result = e1
                .length
                .partial_cmp(&e2.length)
                .expect("Failure in comparing values");
        }
        result
    });
    edges.dedup();
}

fn delete_dominated_edges(edges: Vec<Edge>) -> Vec<Edge> {
    let mut indices = ::std::collections::BTreeSet::new();
    for i in 1..edges.len() {
        let first = &edges[i - 1];
        let second = &edges[i];
        // Parallel edges with a different speed class are all kept: which one
        // is faster depends on the consumer's km/h mapping.
        if !(first.source_osm == second.source_osm
            && first.dest_osm == second.dest_osm
            && first.speed_class == second.speed_class)
        {
            continue;
        }
        if first.length <= second.length {
            indices.insert(i);
        }
    }
    edges
        .into_iter()
        .enumerate()
        .filter(|(i, _)| !indices.contains(i))
        .map(|(_, e)| e)
        .collect()
}

pub type OsmNodeId = u64;
pub type Latitude = f64;
pub type Longitude = f64;

#[derive(serde::Serialize, serde::Deserialize, Clone, Copy, Debug)]
pub struct Node {
    pub osm_id: OsmNodeId,
    pub lat: Latitude,
    pub long: Longitude,
}

impl Transform for Node {
    fn transform_coordinates<F: TransformClosure>(
        &mut self,
        f: &mut F,
    ) -> proj4rs::errors::Result<()> {
        f(self.long, self.lat, 0.0).map(|(x, y, _)| {
            self.long = x;
            self.lat = y;
        })
    }
}

impl Node {
    pub fn new(osm_id: OsmNodeId, lat: Latitude, long: Longitude) -> Node {
        Node { osm_id, lat, long }
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct Edge {
    pub source_osm: OsmNodeId,
    pub dest_osm: OsmNodeId,
    pub length: f64,
    /// Speed-limit classification; `None` for networks that do not classify
    /// (the mode's own speed applies).
    pub speed_class: Option<SpeedClass>,
}

impl Edge {
    pub fn new(source_osm: OsmNodeId, dest_osm: OsmNodeId) -> Edge {
        Edge::with_speed_class(source_osm, dest_osm, None)
    }

    pub fn with_speed_class(
        source_osm: OsmNodeId,
        dest_osm: OsmNodeId,
        speed_class: Option<SpeedClass>,
    ) -> Edge {
        Edge {
            source_osm,
            dest_osm,
            length: -1.0,
            speed_class,
        }
    }
}

impl PartialEq for Edge {
    fn eq(&self, rhs: &Self) -> bool {
        self.source_osm == rhs.source_osm
            && self.dest_osm == rhs.dest_osm
            && self.length == rhs.length
            && self.speed_class == rhs.speed_class
    }
}

/// Projects a node's WGS84 coordinates from `from` to `to`, returning (x, y).
fn project(from: &proj4rs::Proj, to: &proj4rs::Proj, n: &Node) -> (f64, f64) {
    let mut p = geo::Point::new(n.long, n.lat).to_radians();
    proj4rs::transform::transform(from, to, &mut p).unwrap();
    (p.x(), p.y())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::test_utils::assert_distance_eq;

    fn projected_distance(a: &Node, b: &Node) -> f64 {
        let from = proj4rs::Proj::from_epsg_code(4326).unwrap();
        let to = proj4rs::Proj::from_epsg_code(4839).unwrap();
        let (ax, ay) = project(&from, &to, a);
        let (bx, by) = project(&from, &to, b);
        (ax - bx).hypot(ay - by)
    }

    #[test]
    fn test_distance_with_crs() {
        let source = Node::new(1, 51.2075825, 3.2284262);
        let target = Node::new(2, 51.2076861, 3.2286302);
        assert_distance_eq(projected_distance(&source, &target), 18.315216245523892);

        let source = Node::new(1, 51.207997, 3.22208);
        let target = Node::new(2, 51.208031, 3.2220472);
        assert_distance_eq(projected_distance(&source, &target), 4.418689127008047);
    }
}
