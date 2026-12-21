//! Country-neutral classification of a way's speed limit.
//!
//! osmtools does not turn this into a speed: it records what OSM states (an
//! explicit limit, an implicit-limit zone, the road class) and leaves the
//! mapping to km/h, which depends on national rules, to the consumer.
use osmpbfreader::Tags;

/// What OSM says about a way's speed limit. Written as the edge columns
/// `maxspeed_kmh`, `maxspeed_zone` and `highway`.
#[derive(
    serde::Serialize,
    serde::Deserialize,
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
)]
pub struct SpeedClass {
    /// Explicit numeric `maxspeed` in whole km/h (mph converted).
    pub maxspeed_kmh: Option<u32>,
    /// Implicit-limit `maxspeed` value, country prefix removed.
    pub maxspeed_zone: Option<SpeedZone>,
    pub highway: Option<Highway>,
}

impl SpeedClass {
    pub fn from_tags(tags: &Tags) -> SpeedClass {
        let maxspeed = tags.get("maxspeed").map(|s| s.trim());
        SpeedClass {
            maxspeed_kmh: maxspeed.and_then(parse_explicit_kmh),
            maxspeed_zone: maxspeed.and_then(SpeedZone::parse),
            highway: tags.get("highway").map(|h| Highway::parse(h)),
        }
    }
}

/// Parse an explicit limit: `50`, `50 km/h`, `50km/h`, `30 mph`, or the first
/// value of `70;50`. Anything else (zones, `signals`, `variable`) is `None`.
fn parse_explicit_kmh(value: &str) -> Option<u32> {
    let head = value.split(';').next().unwrap_or(value).trim();
    let digits_end = head
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(head.len());
    let number: f64 = head[..digits_end].parse().ok()?;
    let unit = head[digits_end..].trim();
    let kmh = match unit {
        "" | "km/h" | "kmh" | "kph" => number,
        "mph" => number * 1.609_344,
        _ => return None,
    };
    (kmh > 0.0).then(|| kmh.round() as u32)
}

macro_rules! str_enum {
    ($(#[$meta:meta])* $name:ident { $($variant:ident => $s:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(serde::Serialize, serde::Deserialize, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
        pub enum $name { $($variant),+ }

        impl $name {
            /// All values in declaration order; the consumer's Enum categories.
            pub const ALL: &'static [&'static str] = &[$($s),+];

            pub fn as_str(self) -> &'static str {
                match self { $($name::$variant => $s),+ }
            }
        }
    };
}

str_enum!(
    /// Implicit `maxspeed` values (`DE:urban`, `AT:rural`, `none`, ...).
    SpeedZone {
        Urban => "urban",
        Rural => "rural",
        Motorway => "motorway",
        Zone30 => "zone30",
        Zone20 => "zone20",
        LivingStreet => "living_street",
        Walk => "walk",
        BicycleRoad => "bicycle_road",
        None => "none",
    }
);

impl SpeedZone {
    fn parse(value: &str) -> Option<SpeedZone> {
        // Strip a country prefix such as `DE:` or `AT:`.
        let zone = match value.split_once(':') {
            Some((cc, rest)) if cc.len() == 2 && cc.chars().all(|c| c.is_ascii_uppercase()) => rest,
            _ => value,
        };
        Some(match zone {
            "urban" => SpeedZone::Urban,
            "rural" => SpeedZone::Rural,
            "motorway" => SpeedZone::Motorway,
            "zone30" | "zone:30" => SpeedZone::Zone30,
            "zone20" | "zone:20" => SpeedZone::Zone20,
            "living_street" => SpeedZone::LivingStreet,
            "walk" => SpeedZone::Walk,
            "bicycle_road" => SpeedZone::BicycleRoad,
            "none" => SpeedZone::None,
            _ => return None,
        })
    }
}

str_enum!(
    /// `highway` values of the car network; anything else is `Other`.
    Highway {
        Motorway => "motorway",
        Trunk => "trunk",
        Primary => "primary",
        Secondary => "secondary",
        Tertiary => "tertiary",
        MotorwayLink => "motorway_link",
        TrunkLink => "trunk_link",
        PrimaryLink => "primary_link",
        SecondaryLink => "secondary_link",
        TertiaryLink => "tertiary_link",
        Unclassified => "unclassified",
        Residential => "residential",
        LivingStreet => "living_street",
        Service => "service",
        Other => "other",
    }
);

impl Highway {
    fn parse(value: &str) -> Highway {
        match value {
            "motorway" => Highway::Motorway,
            "trunk" => Highway::Trunk,
            "primary" => Highway::Primary,
            "secondary" => Highway::Secondary,
            "tertiary" => Highway::Tertiary,
            "motorway_link" => Highway::MotorwayLink,
            "trunk_link" => Highway::TrunkLink,
            "primary_link" => Highway::PrimaryLink,
            "secondary_link" => Highway::SecondaryLink,
            "tertiary_link" => Highway::TertiaryLink,
            "unclassified" => Highway::Unclassified,
            "residential" => Highway::Residential,
            "living_street" => Highway::LivingStreet,
            "service" => Highway::Service,
            _ => Highway::Other,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn class(kv: &[(&str, &str)]) -> SpeedClass {
        let mut t = Tags::new();
        for (k, v) in kv {
            t.insert((*k).into(), (*v).into());
        }
        SpeedClass::from_tags(&t)
    }

    #[test]
    fn explicit_limits() {
        let kmh = |v| class(&[("maxspeed", v)]).maxspeed_kmh;
        assert_eq!(kmh("30"), Some(30));
        assert_eq!(kmh("50 km/h"), Some(50));
        assert_eq!(kmh("50km/h"), Some(50));
        assert_eq!(kmh("70;50"), Some(70));
        assert_eq!(kmh("30 mph"), Some(48));
        assert_eq!(kmh("0"), None);
        assert_eq!(kmh("DE:urban"), None);
        assert_eq!(kmh("signals"), None);
        assert_eq!(kmh("variable"), None);
    }

    #[test]
    fn zones_are_country_neutral() {
        let zone = |v| class(&[("maxspeed", v)]).maxspeed_zone;
        assert_eq!(zone("DE:urban"), Some(SpeedZone::Urban));
        assert_eq!(zone("AT:rural"), Some(SpeedZone::Rural));
        assert_eq!(zone("DE:zone:30"), Some(SpeedZone::Zone30));
        assert_eq!(zone("DE:zone30"), Some(SpeedZone::Zone30));
        assert_eq!(zone("none"), Some(SpeedZone::None));
        assert_eq!(zone("walk"), Some(SpeedZone::Walk));
        assert_eq!(zone("50"), None);
        assert_eq!(zone("signals"), None);
    }

    #[test]
    fn highway_classes() {
        assert_eq!(
            class(&[("highway", "primary")]).highway,
            Some(Highway::Primary)
        );
        assert_eq!(class(&[("highway", "road")]).highway, Some(Highway::Other));
        assert_eq!(class(&[]).highway, None);
    }

    #[test]
    fn all_lists_match_as_str() {
        assert_eq!(SpeedZone::ALL.len(), 9);
        assert_eq!(
            Highway::ALL[Highway::Other as usize],
            Highway::Other.as_str()
        );
    }
}
