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
use std::path::{Path, PathBuf};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::thread::spawn;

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

pub struct Loader<Filter: EdgeFilter> {
    pbf_path: PathBuf,
    edge_filter: Filter,
    filter_geometry: Option<Polygon>,
    pub source_crs: u16,
    pub target_crs: u16,
    reverse_edges: bool,
}

#[derive(Default)]
pub struct OsmLoaderBuilder<Filter: EdgeFilter> {
    pbf_path: Option<PathBuf>,
    edge_filter: Option<Filter>,
    filter_geometry: Option<Polygon>,
    target_crs: Option<u16>,
    reverse_edges: Option<bool>,
}

#[allow(dead_code)]
impl<Filter: EdgeFilter> OsmLoaderBuilder<Filter> {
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
    pub fn edge_filter<VALUE: Into<Filter>>(&mut self, value: VALUE) -> &mut Self {
        let new = self;
        new.edge_filter = Some(value.into());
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
    pub fn reverse_edges<VALUE: Into<bool>>(&mut self, value: VALUE) -> &mut Self {
        let new = self;
        new.reverse_edges = Some(value.into());
        new
    }
    pub fn build(&self) -> Result<Loader<Filter>, LoaderBuildError> {
        let target_crs = self
            .target_crs
            .as_ref()
            .expect("Requires CRS to be set for any calculation");
        let source_crs = 4326;
        Ok(Loader {
            pbf_path: match self.pbf_path {
                Some(ref value) => Clone::clone(value),
                None => {
                    return Err(LoaderBuildError {
                        source: "pbf_path".into(),
                    })
                }
            },
            edge_filter: match self.edge_filter {
                Some(ref value) => Clone::clone(value),
                None => {
                    return Err(LoaderBuildError {
                        source: "edge_filter".into(),
                    })
                }
            },
            filter_geometry: Clone::clone(&self.filter_geometry),
            source_crs,
            target_crs: *target_crs,
            reverse_edges: match self.reverse_edges {
                Some(ref value) => Clone::clone(value),
                None => false,
            },
        })
    }
}

#[allow(clippy::too_many_arguments)]
impl<Filter: EdgeFilter> Loader<Filter> {
    /// Loads the graph from a pbf file.
    pub fn load_graph(&self) -> (Vec<Node>, Vec<Edge>) {
        debug!(
            "Extracting data out of: {}",
            self.pbf_path
                .to_str()
                .expect("Path could not be converted to string")
        );
        let fs = File::open(self.pbf_path.as_path()).unwrap();
        let mut reader = OsmPbfReader::new(fs);

        let (id_sender, id_receiver) = channel();
        let set_receiver = self.collect_node_ids(id_receiver);
        let mut edges: Vec<Edge> = reader
            .par_iter()
            .flat_map(|obj| {
                if let Ok(OsmObj::Way(w)) = obj {
                    self.process_way(&w, &id_sender)
                } else {
                    Vec::new()
                }
            })
            .collect();
        debug!("Collected {} edges", edges.len());
        reader.rewind().expect("Can't rewind pbf file!");
        drop(id_sender);

        let id_set = set_receiver.recv().expect("Did not get node ids");
        let mut skipped_nodes = 0;

        let mut nodes: Vec<Node> = reader
            .par_iter()
            .filter_map(|obj| {
                if let Ok(OsmObj::Node(n)) = obj {
                    if id_set.contains(&n.id) {
                        let lat = f64::from(n.decimicro_lat) / 10_000_000.0;
                        let lng = f64::from(n.decimicro_lon) / 10_000_000.0;
                        let point = geo::Point::new(lng, lat);
                        if self
                            .filter_geometry
                            .as_ref()
                            .is_some_and(|f| !f.contains(&point))
                        {
                            skipped_nodes += 1;
                            None
                        } else {
                            Some(Node::new(n.id.0.try_into().unwrap(), lat, lng))
                        }
                    } else {
                        None
                    }
                } else {
                    None
                }
            })
            .collect();

        debug!("Collected {} nodes", nodes.len());
        if self.filter_geometry.is_some() {
            debug!("Filtering nodes and edges based on geometry");
            let map: FxHashMap<OsmNodeId, (usize, &Node)> =
                nodes.iter().enumerate().map(|n| (n.1.osm_id, n)).collect();
            let mut edges_replace: Vec<Edge> = vec![];
            for edge in edges {
                if map.contains_key(&edge.source_osm) & map.contains_key(&edge.dest_osm) {
                    edges_replace.push(edge);
                }
            }
            edges = edges_replace;
        }

        self.rename_node_ids_and_calculate_node_metrics(&mut nodes, &mut edges);

        debug!("Deleting duplicate and dominated edges");

        self.delete_duplicate_edges(&mut edges);
        edges = self.delete_dominated_edges(edges);
        (nodes, edges)
    }

    fn collect_node_ids(
        &self,
        ids: Receiver<osmpbfreader::NodeId>,
    ) -> Receiver<FxHashSet<osmpbfreader::NodeId>> {
        let (send, recv) = channel();

        spawn(move || {
            let mut set = FxHashSet::default();
            for id in ids {
                set.insert(id);
            }
            send.send(set)
                .expect("Cannot send node ids back to main thread");
        });
        recv
    }

    fn process_way(&self, w: &Way, id_sender: &Sender<osmpbfreader::NodeId>) -> Vec<Edge> {
        let mut edges = Vec::new();
        if self.edge_filter.is_invalid(&w.tags) {
            return edges;
        }
        let is_one_way = !self.reverse_edges && self.is_one_way(w);
        let speed_class = self.edge_filter.speed_class(&w.tags);
        for (index, node) in w.nodes[0..(w.nodes.len() - 1)].iter().enumerate() {
            id_sender.send(*node).expect("could not send id to id set");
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

        id_sender
            .send(*w.nodes.last().unwrap())
            .expect("could not send id to id set");
        edges
    }
    fn is_one_way(&self, way: &Way) -> bool {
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

    fn rename_node_ids_and_calculate_node_metrics(&self, nodes: &mut [Node], edges: &mut [Edge]) {
        // Build the projections once and project every node once.
        let from = proj4rs::Proj::from_epsg_code(self.source_crs).unwrap();
        let to = proj4rs::Proj::from_epsg_code(self.target_crs).unwrap();
        let map: FxHashMap<OsmNodeId, (f64, f64)> = nodes
            .iter()
            .map(|n| (n.osm_id, project(&from, &to, n)))
            .collect();
        for e in edges.iter_mut() {
            let (sx, sy) = map[&e.source_osm];
            let (dx, dy) = map[&e.dest_osm];
            e.length = (sx - dx).hypot(sy - dy);
        }
    }

    fn delete_duplicate_edges(&self, edges: &mut Vec<Edge>) {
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

    fn delete_dominated_edges(&self, edges: Vec<Edge>) -> Vec<Edge> {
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
