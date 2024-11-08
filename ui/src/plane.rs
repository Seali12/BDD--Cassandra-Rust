use walkers::{extras::Style, Position};

#[derive(Clone)]
pub struct Plane {
    pub position: Position,
    pub name: String,
    pub icon: String,
    pub style: Style,
}
impl Plane {
    pub fn new(longitude: f64, latitude: f64, name: String) -> Self {
        Self {
            position: Position::from_lon_lat(longitude, latitude),
            name,
            icon: "✈️".to_string(),
            style: Style::default(),
        }
    }
}
