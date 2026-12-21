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
use super::pbf::{MetricIndices, Node};
use super::speed_class::SpeedClass;
use super::units::*;

use geo::{Distance, Euclidean};
use geo_types::Point;
use osmpbfreader::Tags;
use proj4rs::proj;
use smartstring::{LazyCompact, SmartString};

use std::rc::Rc;

#[derive(Debug)]
pub enum MetricError {
    UnknownMetric,
    NonFiniteTime(f64, f64),
}

pub type MetricResult<T> = Result<T, MetricError>;

pub trait Metric {
    fn name(&self) -> String;
}

macro_rules! metric {
    ($t:ty) => {
        impl Metric for $t {
            fn name(&self) -> String {
                stringify!($t).to_owned()
            }
        }
    };
}

pub trait TagMetric<T>: Metric {
    fn calc(&self, tags: &Tags) -> MetricResult<T>;
}

pub trait NodeMetric<T>: Metric {
    fn calc(&self, source: &Node, target: &Node, from_crs: u16, to_crs: u16) -> MetricResult<T>;
}

pub trait CostMetric<T>: Metric {
    fn calc(&self, costs: &[f64], map: &MetricIndices) -> MetricResult<T>;
}

#[allow(dead_code)]
#[derive(Debug)]
pub struct Distance_;
metric!(Distance_);

impl NodeMetric<Meters> for Distance_ {
    fn calc(
        &self,
        source: &Node,
        target: &Node,
        from_crs: u16,
        target_crs: u16,
    ) -> MetricResult<Meters> {
        let src_proj = proj::Proj::from_epsg_code(from_crs).unwrap();
        let target_proj = proj::Proj::from_epsg_code(target_crs).unwrap();
        let mut source_point = Point::new(source.long, source.lat).to_radians();
        let mut target_point = Point::new(target.long, target.lat).to_radians();
        proj4rs::transform::transform(&src_proj, &target_proj, &mut source_point).unwrap();
        proj4rs::transform::transform(&src_proj, &target_proj, &mut target_point).unwrap();
        Ok(Meters(Euclidean.distance(source_point, target_point)))
    }
}

#[allow(dead_code)]
pub struct TravelTime<D: Metric, S: Metric> {
    distance: Rc<D>,
    speed: Rc<S>,
}

impl<D, S> Metric for TravelTime<D, S>
where
    D: Metric,
    S: Metric,
{
    fn name(&self) -> String {
        format!(
            "TravelTime: {} / {}",
            self.distance.name(),
            self.speed.name()
        )
    }
}

impl<D, S> TravelTime<D, S>
where
    D: Metric,
    S: Metric,
{
    pub fn new(distance: Rc<D>, speed: Rc<S>) -> TravelTime<D, S> {
        TravelTime { distance, speed }
    }
}

impl<D, S> CostMetric<Seconds> for TravelTime<D, S>
where
    D: Metric,
    S: Metric,
{
    fn calc(&self, costs: &[f64], map: &MetricIndices) -> MetricResult<Seconds> {
        let dist_index = *map
            .get(&self.distance.name())
            .ok_or(MetricError::UnknownMetric)?;
        let speed_index = *map
            .get(&self.speed.name())
            .ok_or(MetricError::UnknownMetric)?;

        let dist = Meters(costs[dist_index]);
        let speed = KilometersPerHour(costs[speed_index]);
        let time = dist / MetersPerSecond::from(speed);

        if time.0.is_finite() {
            Ok(time)
        } else {
            Err(MetricError::NonFiniteTime(dist.0, speed.0))
        }
    }
}

impl<T> CostMetric<f64> for T
where
    T: CostMetric<Seconds>,
{
    fn calc(&self, costs: &[f64], map: &MetricIndices) -> MetricResult<f64> {
        CostMetric::<Seconds>::calc(self, costs, map).map(|c| c.0)
    }
}

impl<T> NodeMetric<f64> for T
where
    T: NodeMetric<Meters>,
{
    fn calc(&self, source: &Node, target: &Node, from_crs: u16, to_crs: u16) -> MetricResult<f64> {
        NodeMetric::<Meters>::calc(self, source, target, from_crs, to_crs).map(|c| c.0)
    }
}

impl<T> TagMetric<f64> for T
where
    T: TagMetric<KilometersPerHour>,
{
    fn calc(&self, tags: &Tags) -> MetricResult<f64> {
        TagMetric::<KilometersPerHour>::calc(self, tags).map(|c| c.0)
    }
}

#[allow(dead_code)]
pub struct UnsuitDistMetric<U, D> {
    distance: Rc<D>,
    unsuitability: Rc<U>,
}

impl<U, D> Metric for UnsuitDistMetric<U, D>
where
    D: Metric,
    U: Metric,
{
    fn name(&self) -> String {
        format!(
            "UnsuitDistMetric: {} / {}",
            self.distance.name(),
            self.unsuitability.name()
        )
    }
}

impl<D, U> UnsuitDistMetric<U, D>
where
    D: Metric,
    U: Metric,
{
    #[allow(dead_code)]
    pub fn new(distance: Rc<D>, unsuitability: Rc<U>) -> Self {
        UnsuitDistMetric {
            distance,
            unsuitability,
        }
    }
}

impl<D, U> CostMetric<f64> for UnsuitDistMetric<U, D>
where
    D: Metric,
    U: Metric,
{
    fn calc(&self, costs: &[f64], map: &MetricIndices) -> MetricResult<f64> {
        let dist_index = *map
            .get(&self.distance.name())
            .ok_or(MetricError::UnknownMetric)?;
        let unsuitability_index = *map
            .get(&self.unsuitability.name())
            .ok_or(MetricError::UnknownMetric)?;

        let dist = costs[dist_index];
        let unsuitability = costs[unsuitability_index];
        Ok(unsuitability * dist)
    }
}

#[allow(dead_code)]
pub struct BicycleUnsuitability;
metric!(BicycleUnsuitability);

impl TagMetric<f64> for BicycleUnsuitability {
    fn calc(&self, tags: &Tags) -> MetricResult<f64> {
        let bicycle_tag = tags.get("bicycle");
        if tags.get("cycleway").is_some()
            || bicycle_tag.is_some() && bicycle_tag != Some(&SmartString::<LazyCompact>::from("no"))
        {
            return Ok(0.5);
        }

        let side_walk: Option<&str> = tags.get("sidewalk").map(smartstring::alias::String::as_ref);
        if side_walk == Some("yes") {
            return Ok(1.0);
        }

        let street_type = tags.get("highway").map(smartstring::alias::String::as_ref);
        let unsuitability = match street_type {
            Some("primary") => 5.0,
            Some("primary_link") => 5.0,
            Some("secondary") => 4.0,
            Some("secondary_link") => 4.0,
            Some("tertiary") => 3.0,
            Some("tertiary_link") => 3.0,
            Some("road") => 3.0,
            Some("bridleway") => 3.0,
            Some("unclassified") => 2.0,
            Some("residential") => 2.0,
            Some("traffic_island") => 2.0,
            Some("living_street") => 1.0,
            Some("service") => 1.0,
            Some("track") => 1.0,
            Some("platform") => 1.0,
            Some("pedestrian") => 1.0,
            Some("path") => 1.0,
            Some("footway") => 1.0,
            Some("cycleway") => 0.5,
            _ => 6.0,
        };
        Ok(unsuitability)
    }
}

#[allow(dead_code)]
pub struct EdgeCount;
metric!(EdgeCount);

impl TagMetric<f64> for EdgeCount {
    fn calc(&self, _: &Tags) -> MetricResult<f64> {
        Ok(1.0)
    }
}

pub trait EdgeFilter: Clone {
    fn is_invalid(&self, tags: &Tags) -> bool;
    /// Per-way speed-limit classification written as the `maxspeed_kmh`,
    /// `maxspeed_zone` and `highway` edge columns; `None` (the default)
    /// writes nulls, meaning "use the mode's speed".
    fn speed_class(&self, _tags: &Tags) -> Option<SpeedClass> {
        None
    }
}

#[allow(dead_code)]
#[derive(Clone, Default)]
pub struct BicycleEdgeFilter;

impl EdgeFilter for BicycleEdgeFilter {
    fn is_invalid(&self, tags: &Tags) -> bool {
        let bicycle_tag = tags.get("bicycle");
        if bicycle_tag == Some(&SmartString::<LazyCompact>::from("no")) {
            return true;
        }
        if tags.get("cycleway").is_some()
            || bicycle_tag.is_some() && bicycle_tag != Some(&SmartString::<LazyCompact>::from("no"))
        {
            return false;
        }

        let street_type = tags.get("highway").map(smartstring::alias::String::as_ref);
        let side_walk: Option<&str> = tags.get("sidewalk").map(smartstring::alias::String::as_ref);
        let has_side_walk: bool = match side_walk {
            Some(s) => s != "no",
            None => false,
        };
        if has_side_walk {
            return false;
        }
        matches!(
            street_type,
            Some("motorway")
                | Some("steps")
                | Some("corridor")
                | Some("elevator")
                | Some("escalator")
                | Some("motor")
                | Some("proposed")
                | Some("abandoned")
                | Some("platform")
                | Some("raceway")
                | Some("motorway_link")
                | Some("trunk")
                | Some("trunk_link")
                | Some("rest_area")
                | Some("construction")
                | Some("service")
                | None
        )
    }
}

#[allow(dead_code)]
#[derive(Clone, Default)]
pub struct WalkingEdgeFilter;

impl EdgeFilter for WalkingEdgeFilter {
    fn is_invalid(&self, tags: &Tags) -> bool {
        let walking_tag = tags.get("walking");
        if walking_tag == Some(&SmartString::<LazyCompact>::from("no")) {
            return true;
        }

        let street_type = tags.get("highway").map(smartstring::alias::String::as_ref);
        let side_walk: Option<&str> = tags.get("sidewalk").map(smartstring::alias::String::as_ref);
        let has_side_walk: bool = match side_walk {
            Some(s) => s != "no",
            None => false,
        };
        if has_side_walk {
            return false;
        }
        matches!(
            street_type,
            Some("motorway")
                | Some("motorway_link")
                | Some("motor")
                | Some("proposed")
                | Some("construction")
                | Some("abandoned")
                | Some("platform")
                | Some("raceway")
                | Some("trunk")
                | Some("trunk_link")
                | None
        )
    }
}
#[allow(dead_code)]
#[derive(Clone, Default)]
pub struct CarEdgeFilter;

impl EdgeFilter for CarEdgeFilter {
    fn speed_class(&self, tags: &Tags) -> Option<SpeedClass> {
        Some(SpeedClass::from_tags(tags))
    }

    fn is_invalid(&self, tags: &Tags) -> bool {
        let street_type = tags.get("highway").map(smartstring::alias::String::as_ref);
        matches!(
            street_type,
            Some("footway")
                | Some("cycleway")
                | Some("path")
                | Some("pedestrian")
                | Some("steps")
                | Some("track")
                | Some("corridor")
                | Some("elevator")
                | Some("escalator")
                | Some("proposed")
                | Some("construction")
                | Some("bridleway")
                | Some("abandoned")
                | Some("platform")
                | Some("raceway")
                | Some("rest_area")
                | Some("service")
                | None
        )
    }
}

#[cfg(test)]
mod tests {
    use crate::pbfextractor::metrics;
    use crate::utils::test_utils::assert_distance_eq;

    use super::*;
    use crate::pbfextractor::speed_class::{Highway, SpeedZone};

    fn tags(kv: &[(&str, &str)]) -> Tags {
        let mut t = Tags::new();
        for (k, v) in kv {
            t.insert((*k).into(), (*v).into());
        }
        t
    }

    #[test]
    fn only_car_classifies_speed() {
        let primary = tags(&[("highway", "primary"), ("maxspeed", "DE:urban")]);
        let class = CarEdgeFilter.speed_class(&primary).unwrap();
        assert_eq!(class.maxspeed_kmh, None);
        assert_eq!(class.maxspeed_zone, Some(SpeedZone::Urban));
        assert_eq!(class.highway, Some(Highway::Primary));
        assert!(WalkingEdgeFilter.speed_class(&primary).is_none());
    }

    #[test]
    fn test_distance_with_crs() {
        let source = Node {
            osm_id: 1,
            lat: 51.2075825,
            long: 3.2284262,
        };
        let target = Node {
            osm_id: 2,
            lat: 51.2076861,
            long: 3.2286302,
        };
        let from_crs = 4326;
        let to_crs = 4839;

        let dist: Result<metrics::Meters, MetricError> =
            Distance_.calc(&source, &target, from_crs, to_crs);
        assert_distance_eq(dist.unwrap().0, 18.315216245523892);

        let source = Node {
            osm_id: 1,
            lat: 51.207997,
            long: 3.22208,
        };
        let target = Node {
            osm_id: 2,
            lat: 51.208031,
            long: 3.2220472,
        };
        let from_crs = 4326;
        let to_crs = 4839;

        let dist: Result<metrics::Meters, MetricError> =
            Distance_.calc(&source, &target, from_crs, to_crs);
        assert_distance_eq(dist.unwrap().0, 4.418689127008047);
    }
}
