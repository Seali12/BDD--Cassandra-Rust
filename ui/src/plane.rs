use walkers::{extras::Style, Position};

pub struct Plane<'a> {
    pub position: Position,
    pub name : String,
    pub icon: &'a str,
    pub style: Style,
}
impl Plane<'_> {
    pub fn new(longitude: f64, latitude: f64) -> Self {
        Self {
            position: Position::from_lon_lat(longitude, latitude),
            name: "Plane".to_string(),
            icon: "✈️",
            style: Style::default(),
        }
    }
}
